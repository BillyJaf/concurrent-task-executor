# Concurrent Task Executor

A zero-dependency Rust concurrent task executor backed by a bounded FIFO queue and a fixed pool of OS worker threads, built strictly on the Rust standard library (`std`).

It decouples **multi-producer task submission** (`Producer`) from **single-owner lifecycle management** (`Executor`), returning typed [`TaskHandle<R>`](src/task.rs) completion handles with caller-chosen backpressure, full panic isolation, and RAII shutdown safety.

## Features

- **Zero external dependencies:** Implemented solely with `std::sync` (`Mutex`, `Condvar`, `mpsc::sync_channel`, `Arc`) and `std::thread`.
- **Safe multi-producer concurrency:** Mint and `Clone` lightweight `Producer` handles freely across threads (`&self` submission) while keeping shutdown authority strictly on the single owning `Executor`.
- **Caller-chosen backpressure:** Mix non-blocking (`try_submit`), blocking (`submit`), and deadline-bounded (`submit_timeout`) submissions over the same bounded FIFO queue.
- **Typed outcomes & fire-and-forget:** Retrieve `Result<R, TaskError>` via single-consumption `TaskHandle::join(self)`, or drop the handle to run tasks fire-and-forget.
- **Panic isolation & lock-poisoning protection:** Unwinding panics in user closures, panicking `Drop` implementations on detached return values or custom panic payloads, and panicking `Drop`s on cancelled/rejected tasks never terminate worker threads or poison the queue mutex.
- **Explicit & RAII shutdown:** Choose between draining all queued work (`shutdown_drain`) or cancelling unstarted queued work immediately (`shutdown_now`), backed by configurable `Drop` behaviour (`ShutdownPolicy::Drain` by default, or `ShutdownPolicy::Now`).
- **Silent by default:** No hardcoded stdout/stderr logging; lightweight read-only metrics (`worker_count`, `queue_len`, `queue_capacity`) are exposed directly.

## Architecture

The executor separates work into three entities coordinated by `Executor`:

```text
  +---------------+   submit / try_submit /   +---------------+   pop   +---------------+
  |  Producer(s)  | ----- submit_timeout ---> | Bounded Queue | ------> |  Worker Pool  |
  | (Caller Side) |                           |  FIFO + State |         |  (OS Threads) |
  +---------------+                           +---------------+         +---------------+
          ^                                                                     |
          |               TaskHandle<R> (result / panic / cancel)               |
          +---------------------------------------------------------------------+
```

- **`Executor`:** Creates the shared `BoundedQueue`, spawns and owns the worker threads, mints `Producer` handles, and exclusively owns shutdown (`!Clone`).
- **`Producer`:** Lightweight `Clone`-able handle holding an `Arc<BoundedQueue>` for concurrent submission from any caller thread.
- **`BoundedQueue`:** Fixed-capacity `VecDeque<Task>` paired with an explicit `LifecycleState` (`Running`, `Draining`, `Stopping`) inside a single `Mutex`, coordinated by two `Condvar`s (`not_empty` for workers and `not_full` for producers).
- **Worker Threads:** Fixed OS thread pool that pulls tasks in FIFO order, releases the queue mutex before execution, isolates panics per task, and sends outcomes through a bounded `mpsc::sync_channel(1)`.

For full architectural rationale and the v1 (`v0.1.0`) retrospective, see [`docs/v2-design.md`](docs/v2-design.md).

## Usage Examples

### Basic Submission & Drain Shutdown

```rust
use concurrent_task_executor::Executor;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let executor = Executor::new(4, 16)?;
    let producer = executor.producer();

    let handles: Vec<_> = (0..8)
        .map(|i| producer.submit(move || i * i))
        .collect::<Result<_, _>>()?;

    let results: Vec<_> = handles
        .into_iter()
        .map(|h| h.join())
        .collect::<Result<_, _>>()?;

    assert_eq!(results, vec![0, 1, 4, 9, 16, 25, 36, 49]);

    // Execute any remaining queued tasks and join all worker threads.
    executor.shutdown_drain();
    Ok(())
}
```

### Multi-Producer Submission & Backpressure

```rust
use std::thread;
use std::time::Duration;
use concurrent_task_executor::{Executor, SubmitTimeoutError, TrySubmitError};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let executor = Executor::new(2, 4)?;
    let producer = executor.producer();

    // Clone `Producer` across caller threads without sharing shutdown ownership.
    let bg_producer = producer.clone();
    let thread_handle = thread::spawn(move || {
        bg_producer.submit(|| 10).unwrap().join().unwrap()
    });

    // Fail-fast submission when backpressure should shed load immediately.
    match producer.try_submit(|| 20) {
        Ok(handle) => assert_eq!(handle.join()?, 20),
        Err(TrySubmitError::QueueFull) => { /* queue currently at capacity */ }
        Err(TrySubmitError::ShuttingDown) => { /* executor is shutting down */ }
    }

    // Deadline-bounded submission for latency-sensitive callers.
    match producer.submit_timeout(|| 30, Duration::from_millis(50)) {
        Ok(handle) => assert_eq!(handle.join()?, 30),
        Err(SubmitTimeoutError::TimedOut) => { /* deadline elapsed */ }
        Err(SubmitTimeoutError::ShuttingDown) => { /* executor is shutting down */ }
    }

    assert_eq!(thread_handle.join().unwrap(), 10);
    executor.shutdown_drain();
    Ok(())
}
```

### Panic Isolation, Cancellation & Fire-and-Forget

```rust
use concurrent_task_executor::{Executor, ShutdownPolicy, TaskError};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Configure RAII Drop behaviour if the executor is dropped without an explicit shutdown call.
    let executor = Executor::new(2, 8)?.with_drop_policy(ShutdownPolicy::Now);
    let producer = executor.producer();

    // Panics inside tasks are isolated to their handle; worker threads remain healthy.
    let panicked = producer.submit(|| -> usize { panic!("task failure") })?;
    assert_eq!(panicked.join(), Err(TaskError::Panicked));

    // Fire-and-forget: dropping the handle lets the task run and discards its output.
    producer.submit(|| println!("running detached"))?;

    // Healthy tasks continue executing normally afterwards.
    let ok = producer.submit(|| 42)?;
    assert_eq!(ok.join(), Ok(42));

    // Explicit immediate shutdown cancels unstarted queued tasks (`TaskError::Cancelled`),
    // allows in-flight tasks to finish, and joins all workers.
    executor.shutdown_now();
    Ok(())
}
```

## Public API

All public types are re-exported at the crate root (`concurrent_task_executor::*`).

### `Executor`

| Method | Description |
| :--- | :--- |
| `Executor::new(num_workers: usize, max_queue_size: usize) -> Result<Self, ConfigError>` | Spawns `num_workers` OS threads backed by a bounded queue of `max_queue_size` slots (rejects `0` for either). Defaults `Drop` policy to `ShutdownPolicy::Drain`. |
| `with_drop_policy(self, policy: ShutdownPolicy) -> Self` | Builder-style configuration for the `Drop` shutdown policy (`#[must_use]`). |
| `set_drop_policy(&mut self, policy: ShutdownPolicy)` | Updates the `Drop` shutdown policy in place. |
| `producer(&self) -> Producer` | Mints a `Clone`-able `Producer` handle (`#[must_use]`). |
| `worker_count(&self) -> usize` | Returns the number of worker threads owned by this executor. |
| `queue_len(&self) -> usize` | Returns a point-in-time snapshot of queued tasks. |
| `queue_capacity(&self) -> usize` | Returns the fixed maximum queue capacity. |
| `shutdown_drain(self)` | Rejects new submissions, executes all queued tasks to completion, and joins all workers. |
| `shutdown_now(self)` | Rejects new submissions, cancels all unstarted queued tasks (`TaskError::Cancelled`), lets in-flight tasks finish, and joins all workers. |

Dropping an `Executor` without calling `shutdown_drain` or `shutdown_now` automatically runs its configured `ShutdownPolicy` (`Drain` by default, or `Now`).

### `Producer` (`Clone`)

| Method | Description |
| :--- | :--- |
| `submit<F, R>(&self, f: F) -> Result<TaskHandle<R>, SubmitError>` | Blocks while the queue is full until capacity opens or shutdown begins. |
| `try_submit<F, R>(&self, f: F) -> Result<TaskHandle<R>, TrySubmitError>` | Enqueues immediately or returns `Err(TrySubmitError::QueueFull)` / `ShuttingDown` without blocking. |
| `submit_timeout<F, R>(&self, f: F, timeout: Duration) -> Result<TaskHandle<R>, SubmitTimeoutError>` | Blocks until capacity opens, `timeout` elapses (`TimedOut`), or shutdown begins (`ShuttingDown`). |
| `queue_len(&self) -> usize` | Returns a point-in-time snapshot of queued tasks. |
| `queue_capacity(&self) -> usize` | Returns the fixed maximum queue capacity. |

All submission methods require `F: FnOnce() -> R + Send + 'static` and `R: Send + 'static`.

### `TaskHandle<R>`

| Method | Description |
| :--- | :--- |
| `join(self) -> Result<R, TaskError>` | Blocks until the task completes and returns `Ok(R)`, `Err(TaskError::Panicked)`, or `Err(TaskError::Cancelled)`. Consumes `self` by value to enforce single retrieval. |

### `ShutdownPolicy` & Error Types

All error enums derive `Debug, Clone, Copy, PartialEq, Eq` and implement `std::fmt::Display` and `std::error::Error`. Each submission method has its own error enum so callers never match on impossible variants:

- **`ShutdownPolicy`:** `Drain` *(default)*, `Now`
- **`ConfigError`:** `ZeroWorkers`, `ZeroQueueCapacity`
- **`SubmitError`:** `ShuttingDown`
- **`TrySubmitError`:** `QueueFull`, `ShuttingDown`
- **`SubmitTimeoutError`:** `TimedOut`, `ShuttingDown`
- **`TaskError`:** `Panicked`, `Cancelled`

## Concurrency Model, Correctness & Invariants

### Lifecycle State Machine & Preventing Lost Wakeups

Inside `BoundedQueue`, a single `Mutex<Queue>` guards both the FIFO `VecDeque<Task>` buffer and a 3-variant `LifecycleState` enum:

- **`Running`:** Accepts submissions; idle workers wait on `not_empty`; blocked producers wait on `not_full`.
- **`Draining`:** Rejects new submissions (`ShuttingDown`); broadcasts to both `not_empty` and `not_full`; workers continue popping until the queue is empty, then exit.
- **`Stopping`:** Rejects new submissions (`ShuttingDown`); extracts all unstarted queued tasks via `std::mem::take` under the lock, broadcasts to both `not_empty` and `not_full`, cancels extracted tasks outside the lock, and signals workers to exit after any in-flight task completes.

Guarding `LifecycleState` inside the same `Mutex` as the task buffer makes every predicate check and state transition atomic with respect to `Condvar::wait`. If shutdown state were stored outside the mutex, a worker could observe `Running` on an empty queue and be pre-empted right before entering `not_empty.wait`, missing the shutdown `notify_all()` and deadlocking permanently.

Additional synchronisation invariants:

- **Spurious wakeup safety:** Every `Condvar` wait (`not_empty.wait`, `not_full.wait`, `not_full.wait_timeout`) runs inside a `loop` that re-evaluates queue bounds and `LifecycleState`.
- **Drift-free timeouts:** `submit_timeout` computes a single absolute `Instant` deadline up front (falling back to an unbounded wait on `Instant` overflow) and recomputes remaining time on every wakeup.
- **Targeted signalling outside the lock:** Mutex guards are released before calling `notify_one()` / `notify_all()`, reducing lock contention; enqueues wake one worker (`not_empty.notify_one()`), dequeues wake one producer (`not_full.notify_one()`), and shutdown transitions broadcast to both sides.
- **Zero lock time during user code:** Workers pop a `Task`, release the `MutexGuard`, and execute the closure outside any shared lock for true multi-core parallelism.

### Panic Isolation & Mutex-Poisoning Safety

- **Task execution boundary:** `Task::new` executes the user closure inside `std::panic::catch_unwind(AssertUnwindSafe(...))`. Any panic payload is dropped inside panic isolation *before* sending `Err(TaskError::Panicked)` so even a custom panic payload whose `Drop` panics (or recursively panics) cannot kill the worker or misreport `TaskError::Cancelled`.
- **Detached return values:** Sending the outcome and dropping both the `SyncSender` and any rejected `SendError(Ok(value))` are isolated so a panicking `R::drop` on a fire-and-forget task never terminates a worker thread.
- **Cancelled & rejected tasks:** Tasks rejected on full/shutting-down queues or extracted during `shutdown_now` are always dropped *after* releasing the `Queue` mutex using `Task::safe_drop`, preventing user `Drop` panics from poisoning the shared mutex.
- **Partial startup cleanup:** `Executor::new` constructs `Self` before spawning worker threads; if `thread::spawn` panics midway, `Drop` shuts down and joins every already-spawned worker rather than leaking parked threads.

### Caveats

- **Nested blocking `submit` deadlock:** Calling blocking `Producer::submit` from inside a task running on the same executor's worker pool can deadlock if the queue is full and all workers wait on themselves to drain it. Use `try_submit` or `submit_timeout` for nested submissions.
- **Re-entrant shutdown:** Because `Executor` is `Send`, it can be moved into one of its own tasks. To avoid a self-join deadlock, teardown joins all *other* workers and detaches the currently executing worker's `JoinHandle` (which exits once the task returns). Shut down from an external thread when callers require every worker and queued task to have finished before shutdown returns.
- **Unwind scope:** Panic isolation relies on `std::panic::catch_unwind` (`panic = "unwind"`); `panic = "abort"` and stack overflows cannot be caught in-process.

## Testing & Verification

Requires **Rust 1.88+** (`edition = "2024"`).

```bash
# Run unit tests, integration tests, and doc-tests
cargo test

# Lint all targets
cargo clippy --all-targets -- -D warnings

# Verify formatting
cargo fmt --check

# Build API documentation
cargo doc --no-deps --open
```

The test suite verifies the executor deterministically with `Barrier`s, channels, and atomics across:

- **Unit tests (`src/`):** `Display` / `std::error::Error` implementations, `Task` execution/panic/drop isolation (including recursive panicking `Drop`s), and `BoundedQueue` FIFO/lifecycle invariants.
- **Integration tests (`tests/`):**
  - [`tests/execution.rs`](tests/execution.rs): configuration validation, inspection metrics, FIFO ordering, heterogeneous return types, true barrier-verified parallelism, multi-producer concurrency, and fire-and-forget execution.
  - [`tests/backpressure.rs`](tests/backpressure.rs): `try_submit` rejection & recovery, blocking `submit`, and `submit_timeout` timeout/zero-duration/unblock paths.
  - [`tests/shutdown.rs`](tests/shutdown.rs): idle/drain/immediate shutdown, blocked-producer unblocking, post-shutdown rejection, RAII `Drop` policies (including panic unwind), and re-entrant shutdown/drop inside workers.
  - [`tests/resilience.rs`](tests/resilience.rs): zero pool shrinkage under panicking tasks, panicking `Drop`s on detached return values, panic payloads, cancelled tasks, and rejected submissions, plus high-contention mixed-mode stress testing.
- **Doc-tests:** Runnable examples on crate root, `Executor`, `Producer`, and `TaskHandle`.

## History & Design Doc

- **v2 (`v0.2.0`):** Full redesign and rewrite — see [`docs/v2-design.md`](docs/v2-design.md).
- **v1 (`v0.1.0`):** Frozen initial single-producer proof of concept — [`v0.1.0` release](https://github.com/BillyJaf/concurrent-task-executor/releases/tag/v0.1.0).
