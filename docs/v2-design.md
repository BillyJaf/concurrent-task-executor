# Concurrent Task Executor — v2 Design

- **Status:** Accepted
- **Target Version:** v2 (`v0.2.0`)
- **Baseline:** Frozen v1 implementation ([`v0.1.0`](https://github.com/BillyJaf/concurrent-task-executor/releases/tag/v0.1.0))

---

## 1. Overview & High-Level Architecture

v2 evolves the frozen v1 ([`v0.1.0`](https://github.com/BillyJaf/concurrent-task-executor/releases/tag/v0.1.0)) bounded thread-pool implementation from a single-producer proof of concept into a polished, ergonomic, production-minded concurrent task executor in Rust—preserving the core zero-dependency bounded-queue architecture while addressing v1's major structural limitations.

### Conceptual Model: Three Entities

At a high level, the executor decouples **task submission** from **task execution** across three separate entities—**Producers**, the **Bounded Queue**, and **Workers**—coordinated by a top-level `Executor`:

```text
  +---------------+   submit / try_submit /   +---------------+   pop   +---------------+
  |  Producer(s)  | ----- submit_timeout ---> | Bounded Queue | ------> |  Worker Pool  |
  | (Caller Side) |                           |  FIFO + State |         |  (OS Threads) |
  +---------------+                           +---------------+         +---------------+
          ^                                                                     |
          |               TaskHandle<R> (result / panic / cancel)               |
          +---------------------------------------------------------------------+
```

1. **Producers (Caller-Side):** Any number of `Producer` struct instances held by the caller's own threads (not threads spawned by the executor). Each `Producer` holds an `Arc` reference to the bounded queue, submits `FnOnce() -> R` tasks using a caller-chosen backpressure behaviour, and receives a `TaskHandle<R>` for each task's outcome.
2. **Bounded Queue (Shared Coordination Boundary):** A single fixed-capacity FIFO buffer shared via `Arc` between all producers and workers. It caps memory growth, enforces backpressure when producers outpace workers, tracks the executor's lifecycle state (running, draining, stopping), and coordinates sleep/wakeup signalling between both sides.
3. **Workers (Execution Pool):** A fixed set of long-lived OS threads spawned and owned by the `Executor`. Each worker holds an `Arc` reference to the bounded queue, pulls tasks, executes them concurrently outside any shared lock, isolates task panics, and delivers outcomes back to waiting producers.

The **`Executor`** is the top-level owner that creates the bounded queue, spawns and owns the worker threads, mints `Producer` instances, and holds exclusive authority over lifecycle shutdown.

*(Later sections drill into the concrete Rust API in Section 5 and the internal locking, state-machine, and failure-isolation mechanics in Section 6.)*

---

## 2. Goals

- **Revisit & level up v1 from first principles:** Rebuild the frozen [`v0.1.0`](https://github.com/BillyJaf/concurrent-task-executor/releases/tag/v0.1.0) bounded thread pool with a deeper mental model of concurrent executor design and an additional year of Rust and systems programming experience.
- **Zero external dependencies:** Implement all concurrency primitives—bounded FIFO queue, two-`Condvar` signalling, oneshot task handles, and panic isolation—using only the Rust standard library (`std`).
- **Safe multi-producer submission:** Support concurrent task submission (`&self` and `Clone`-able `Producer` handles) across multiple producer threads while keeping shutdown authority isolated to the owning `Executor`.
- **Typed task outcomes:** Return a `TaskHandle<R>` so callers can await results, observe task panics, or detect cancellation (while keeping fire-and-forget ergonomic when the handle is dropped).
- **Flexible, caller-chosen backpressure:** Expose non-blocking (`try_submit`), blocking (`submit`), and deadline-bounded (`submit_timeout`) submission over the same bounded queue.
- **Resilience & RAII safety:** Isolate user task panics so worker threads stay healthy, avoid mutex poisoning from user `Drop` implementations, and guarantee safe thread shutdown via `Drop`.
- **Idiomatic Rust polish & deterministic tests:** Expose a clean, externally usable public API and error types, remove hardcoded `println!` logging, and verify parallelism, backpressure, panic isolation, and shutdown invariants with deterministic concurrency tests.

---

## 3. Non-Goals

- **External runtime or concurrency dependencies:** No third-party crates (e.g., `crossbeam`, `parking_lot`, `tracing`)—building strictly on `std` keeps the learning focus on core synchronisation primitives.
- **Async / `Future` runtime support:** Cooperative `Future` polling, `Waker`s, and OS I/O reactors are a separate problem domain (and live in a separate project). v2 stays focused on OS-thread execution of `FnOnce` tasks.
- **Work-stealing & priority scheduling:** Per-worker local deques, work-stealing, and priority queues are out of scope for v2 (potential future v3 exploration); v2 intentionally keeps a single shared bounded FIFO queue.
- **Drop-oldest / lossy eviction policies:** Evicting an already-accepted task to make room for a newer submission breaks the contract that once a submission succeeds (`Ok(...)`), that task is guaranteed to run unless the executor is explicitly stopped. Lossy ring-buffer eviction belongs to specialised real-time/telemetry pipelines rather than a general-purpose task executor.
- **Caller-runs backpressure policy:** Executing overflow tasks synchronously on the submitting thread conflates producer and worker execution contexts (breaking isolation and latency predictability on the caller thread).

---

## 4. Retrospective on v1 (`v0.1.0`)

### What Worked Well (Carry Forward)

- **Clean modular decomposition:** Separating executor orchestration, bounded FIFO queueing, and type-erased tasks kept the core architecture simple and dependency-free.
- **Sound wakeup & shutdown discipline:** Guarding shutdown state under the same mutex as the queue prevented lost shutdown signals, while releasing the lock prior to running tasks enabled true parallel execution across workers.
- **Dual shutdown semantics:** Distinguishing between *drain all queued work* and *finish only already-started work* gave callers meaningful lifecycle control.

### High-Level Limitations & Gaps (Address in v2)

- **Single-producer submission model:** Submitting tasks required exclusive mutable access (`&mut self`) to the owning `Executor`, preventing concurrent submission from multiple producer threads and preventing shared/cloneable producer handles.
- **No return values or completion handles:** Task outputs were discarded upon execution, leaving callers with no built-in way to retrieve results, synchronise on task completion, or observe whether a queued task failed or was cancelled.
- **Single backpressure strategy:** Only non-blocking fail-fast rejection (`QueueFull`) was supported, forcing callers that wanted blocking or timed backpressure to build ad-hoc retry loops.
- **No panic isolation:** An uncaught panic inside a user task permanently terminated its worker thread (silently shrinking pool capacity) and propagated to the owner thread during shutdown rather than remaining isolated to the failing task's caller.
- **No RAII (`Drop`) lifecycle safety:** Safe cleanup relied on callers remembering to invoke an explicit shutdown method; dropping the executor prematurely left running tasks and worker threads unmanaged.
- **Library polish & ergonomics gaps:** Hardcoded stdout printing inside library code, an incomplete public API/error surface for external crate consumers, and tests that did not verify real concurrent execution or shutdown invariants.

---

## 5. Public API Design

### Crate, Package, & Module Structure

- **Package & versioning:** Rename the crate in `Cargo.toml` from `async-exec` to **`concurrent-task-executor`** (matching the repository and accurately reflecting a synchronous bounded thread pool) and target version **`0.2.0`** on Rust `edition = "2024"`.
- **Internal modules & flat root exports:** Organise internals into focused private modules (`executor`, `producer`, `queue`, `task`, `error`) and re-export the full public API at the crate root in `src/lib.rs` via `pub use`:
  - `Executor`, `Producer`, `TaskHandle`, `ShutdownPolicy`
  - `ConfigError`, `SubmitError`, `TrySubmitError`, `SubmitTimeoutError`, `TaskError`
- **`Producer` as a standalone struct:** `Producer` is its own lightweight, `Clone`-able public struct (`executor.producer()`) holding an `Arc<BoundedQueue>` reference to the shared bounded queue. All task submission happens exclusively through `Producer` instances, which callers can create or clone across threads to submit tasks concurrently without sharing shutdown authority.

### Construction & Configuration

- **Signature:** `Executor::new(num_workers: usize, max_queue_size: usize) -> Result<Self, ConfigError>`
- **Validation & bounds:**
  - Uses `usize` for both counts (removing v1's `u8` worker-count limit).
  - Rejects `num_workers == 0` (`Err(ConfigError::ZeroWorkers)`) and `max_queue_size == 0` (`Err(ConfigError::ZeroQueueCapacity)`) at construction time, ensuring the executor always has at least one worker and usable queue capacity.
  - Defaults `Drop` behaviour to `ShutdownPolicy::Drain`, adjustable via `set_drop_policy` / `with_drop_policy`.

### Task Submission & Backpressure

v2 separates the **bounded-queue mechanism** from the **caller's backpressure policy** by exposing three explicit per-call submission methods on `Producer` over the same bounded FIFO queue, backed by two condition variables (`not_empty` for workers and `not_full` for blocked producers):

- **`try_submit(task)` — Non-blocking / fail-fast:** Acquires the queue lock and enqueues immediately if capacity is available; otherwise returns `Err(TrySubmitError::QueueFull)` without blocking. Useful for latency-sensitive producers and load-shedding paths.
- **`submit(task)` — Blocking:** Waits on `not_full` until a worker frees a queue slot (or shutdown begins), propagating natural backpressure upstream without busy-retry loops.
- **`submit_timeout(task, timeout)` — Bounded blocking:** Computes an absolute deadline (`Instant::now() + timeout`) and waits on `not_full` in a loop—recomputing remaining time on spurious wakeups so timeouts do not drift—returning `Err(SubmitTimeoutError::TimedOut)` if the deadline expires before a slot opens.

#### Concurrent Submission & Shutdown Interaction
- **Multi-producer safe (`&self` + `Clone` `Producer`):** v2 removes v1's unguarded `tasks_submitted` counter and `task_id` (previously only used for `println!`), so task submission mutates only the mutex-protected bounded queue. This allows `&self` submission and lets callers create or clone any number of `Producer` instances across threads while keeping shutdown authority on the owning `Executor`.
- **Unblocking producers on shutdown:** Initiating shutdown transitions the queue state and calls `not_full.notify_all()`, guaranteeing that any producer blocked in `submit` or `submit_timeout` wakes immediately with its `ShuttingDown` error variant instead of deadlocking.
- **Re-entrancy / self-deadlock hazard (documented caveat):** If tasks running *inside* the worker pool submit nested work using blocking `submit()` when the queue is full, all workers can deadlock waiting on themselves to drain the queue. Nested submissions from inside workers must use `try_submit` or `submit_timeout`.

### Task Return Values & Handles

Submitting a task `F: FnOnce() -> R + Send + 'static` (where `R: Send + 'static`) returns `Result<TaskHandle<R>, E>` (where `E` is the method's submission error type):

- **Backed by `std::sync::mpsc::sync_channel(1)`:** Keeps v2 minimal and stdlib-only (implementing a custom hand-rolled oneshot primitive is deferred as a possible v3 iteration).
- **Single-consumption `join(self)`:** `TaskHandle<R>` exposes a single blocking method, `join(self) -> Result<R, TaskError>`, mirroring `std::thread::JoinHandle::join`. Consuming `self` by value enforces at compile time that each task's owned result `R` can be retrieved at most once.
- **Fire-and-forget without extra methods:** Callers that do not need a return value simply ignore or drop the `TaskHandle<R>`. Dropping the handle closes the channel's `Receiver`; when the worker finishes and attempts to send the outcome, the dropped-receiver error is safely ignored.
- **Minimal `TaskError`:** Captures the only two reasons a submitted task cannot yield an `R`:
  - `TaskError::Panicked` — the user closure panicked during execution (unit variant so `TaskError` can derive `Debug, Clone, Copy, PartialEq, Eq`).
  - `TaskError::Cancelled` — the task was discarded from the queue before execution (e.g., during stop-shutdown), causing the `SyncSender` to drop without sending.

### Shutdown & `Drop` Semantics

v2 keeps v1's two explicit shutdown modes with concise, idiomatic names and backs them with RAII cleanup via `Drop`:

- **`shutdown_drain(self)`:** Transitions the queue to `Draining`, rejects further submissions (`ShuttingDown`), wakes all blocked producers and idle workers, lets workers finish every queued task, and joins all worker threads.
- **`shutdown_now(self)`:** Transitions the queue to `Stopping`, rejects further submissions (`ShuttingDown`), wakes all blocked producers and idle workers, extracts and cancels all unstarted queued tasks outside the lock (resolving their handles with `Err(TaskError::Cancelled)`), lets already-started in-flight tasks finish safely, and joins all worker threads.
- **RAII `Drop` safety (configurable policy, defaulting to `Drain`):**
  - If `Executor` is dropped without an explicit shutdown call (e.g., early `?` return or panic unwind), `Drop` automatically runs the configured `ShutdownPolicy` (`ShutdownPolicy::Drain` by default, or `ShutdownPolicy::Now`), configurable via `set_drop_policy(&mut self, policy: ShutdownPolicy)` (and/or `with_drop_policy(mut self, policy: ShutdownPolicy)`).
  - Both explicit shutdown methods and `Drop` delegate to a single internal teardown helper that drains `self.workers`; when explicit shutdown has already run, `Drop` sees no remaining worker handles and is a no-op.

### Error Handling

All public error types are re-exported at the crate root, derive `Debug, Clone, Copy, PartialEq, Eq`, and implement `std::fmt::Display` and `std::error::Error`. Per-method submission error enums ensure callers never have to match on impossible variants:

- **`ConfigError`:** `ZeroWorkers`, `ZeroQueueCapacity` *(returned by `Executor::new`)*
- **`SubmitError`:** `ShuttingDown` *(returned by blocking `submit`)*
- **`TrySubmitError`:** `QueueFull`, `ShuttingDown` *(returned by `try_submit`)*
- **`SubmitTimeoutError`:** `TimedOut`, `ShuttingDown` *(returned by `submit_timeout`)*
- **`TaskError`:** `Panicked`, `Cancelled` *(returned by `TaskHandle::join`)*

---

## 6. Concurrency & Internal Architecture

*Deep dive into the Rust-level mechanics implementing the three-entity model introduced in Section 1.*

### Ownership Boundaries & Lifecycle State Machine

- **Ownership separation across entities:**
  - **`Executor`** uniquely owns the worker threads (`workers: Vec<JoinHandle<()>>`), `drop_policy: ShutdownPolicy`, and an `Arc<BoundedQueue>` reference. Because `Executor` is not `Clone`, shutdown authority stays strictly single-owner and deterministic.
  - **`Producer` instances** are lightweight, `Clone`-able structs held on caller threads, each storing only an `Arc<BoundedQueue>` reference so arbitrary caller threads (and running tasks) can submit work concurrently without ever being able to shut down or join workers.
  - **Worker threads** each hold an `Arc<BoundedQueue>` reference and loop independently until the lifecycle state signals exit.
- **Explicit 3-state lifecycle enum (`LifecycleState`):** Replaces v1's two independent booleans (`shutdown`, `empty_then_shutdown`) with a single state machine inside the mutex-protected `Queue`, making invalid combinations unrepresentable:
  - `Running`: Accepts new submissions; workers sleep on `not_empty` when the queue is empty.
  - `Draining`: Rejects new submissions (`ShuttingDown`); wakes blocked producers (`not_full.notify_all()`) and workers (`not_empty.notify_all()`); workers keep popping until the queue is empty, then exit.
  - `Stopping`: Rejects new submissions (`ShuttingDown`); wakes blocked producers and workers; queued unstarted tasks are removed via `std::mem::take` and dropped outside the lock; workers exit as soon as any in-flight task finishes.

### Synchronisation & Invariants

The shared bounded queue (`Arc<BoundedQueue>`) encapsulates a single `Mutex<Queue>` paired with two condition variables: `not_empty: Condvar` and `not_full: Condvar`.

- **Lock-guarded predicates (preventing lost wakeups):** Every condition checked before sleeping—queue emptiness, queue fullness, and `LifecycleState` transitions—is both read and modified while holding the `Queue` mutex. No thread can slip between checking a predicate and entering `Condvar::wait`.
- **Spurious wakeup protection:** Every wait (`not_empty.wait`, `not_full.wait`, `not_full.wait_timeout`) sits inside a `while` loop that re-evaluates both the queue bound and `LifecycleState`. For `submit_timeout`, remaining time is recomputed against an absolute `Instant` deadline on each wakeup so timeouts never drift.
- **Signalling discipline:**
  - Enqueuing a task notifies one waiting worker (`not_empty.notify_one()`).
  - Dequeuing a task notifies one blocked producer (`not_full.notify_one()`).
  - Transitioning to `Draining` or `Stopping` broadcasts to both sides (`not_empty.notify_all()` and `not_full.notify_all()`) so neither idle workers nor blocked producers can be stranded.
- **Minimal critical sections:** The `Queue` mutex is held strictly for `VecDeque` push/pop and lifecycle state updates—never while running a user closure, dropping cancelled tasks, or doing I/O.

### Panic Isolation & Lock Poisoning

- **Task-boundary panic isolation:** Workers release the queue `MutexGuard` *before* invoking a task, and execute the user closure inside `std::panic::catch_unwind(std::panic::AssertUnwindSafe(...))`. If a closure unwinds, the worker catches it, stays alive in its loop (preventing silent pool shrinkage), and sends `Err(TaskError::Panicked)` to that task's `TaskHandle<R>` so only the submitting caller observes the failure.
- **Preventing mutex poisoning from user `Drop`s:** When stop-shutdown discards unstarted queued tasks, those tasks are moved out of the `Queue` (`std::mem::take`) *while holding the lock*, the `MutexGuard` is dropped, and only *then* are the cancelled tasks dropped (wrapped in `catch_unwind`). This ensures a panicking `Drop` implementation inside a captured user value cannot poison the shared queue mutex.
- **Complete worker teardown:** Shutdown joins every worker handle unconditionally rather than short-circuiting on the first join error.
- **Scope caveat:** `catch_unwind` isolates standard Rust unwinding panics (`panic = "unwind"`); `panic = "abort"`, stack overflows, or UB-induced process crashes cannot be intercepted in-process.

### Observability & Logging

- **Silent by default:** Remove all hardcoded `println!` calls from library code—keeping stdout clean for downstream applications, avoiding I/O inside critical sections, and honouring the zero-dependency goal.
- **Lightweight state inspection:** Expose read-only inspection methods (`queue_len(&self) -> usize` and `queue_capacity(&self) -> usize` on both `Executor` and `Producer`, plus `worker_count(&self) -> usize` on `Executor`).

---

## 7. Key Design Decisions & Tradeoffs

| Decision | Options Considered | Choice | Rationale |
| :--- | :--- | :--- | :--- |
| **Backpressure API** | (1) Fail-fast only (`try_submit`, as in v1)<br>(2) Blocking only (`submit`)<br>(3) Constructor-configured `BackpressurePolicy` enum<br>(4) Per-call submission trio (`try_submit`, `submit`, `submit_timeout`) | **Per-call submission trio** backed by two `Condvar`s (`not_empty`, `not_full`) | Keeps return/error types honest per call site (`submit` never returns `QueueFull`; blocking behaviour is visible at the call site), lets producers on the same executor mix policies, avoids blocking-only self-deadlock/SLA hazards, and adds minimal complexity (~1 extra `Condvar`). |
| **Drop-oldest eviction** | (1) Support as a backpressure mode<br>(2) Exclude as a Non-Goal | **Exclude (Non-Goal)** | Retroactively evicting an already-accepted task breaks the admission guarantee for other producers and complicates task-handle semantics; belongs in specialised lossy telemetry queues. |
| **Result transport channel** | (1) `std::sync::mpsc::sync_channel(1)`<br>(2) Custom hand-rolled `Arc<(Mutex<State>, Condvar)>` oneshot | **`sync_channel(1)`** *(custom oneshot deferred to v3)* | Zero external dependencies, battle-tested, and automatic sender-drop cancellation detection (`RecvError` → `TaskError::Cancelled`), keeping v2 scope tight. |
| **Task handle & error surface** | (1) Minimal `join(self)` + unit `TaskError::{Panicked, Cancelled}` + drop-for-fire-and-forget<br>(2) Extra `try_join`/`join_timeout`/`submit_detached` + `Box<dyn Any>` panic payload | **Minimal `join(self)` + unit `TaskError`** | Enforces single-consumption at compile time, avoids doubling the submission API surface, keeps `TaskError` `PartialEq`/`Copy`/ergonomic, and stays close to v1's simplicity. |
| **Lifecycle state modelling** | (1) Two booleans (`shutdown`, `empty_then_shutdown`, as in v1)<br>(2) 3-variant `LifecycleState` enum (`Running`, `Draining`, `Stopping`) | **`LifecycleState` enum** | Makes invalid boolean combinations unrepresentable and clarifies exact state transitions in worker and producer loops. |
| **`Drop` shutdown behaviour** | (1) No `Drop` (manual shutdown only, as in v1)<br>(2) Hardcoded `Now` on `Drop`<br>(3) Default `Drain` on `Drop` with configurable `ShutdownPolicy` | **Default `Drain` + configurable `ShutdownPolicy`** | Honours the accepted-task guarantee by default, guarantees RAII cleanup on early returns/panics, lets latency-sensitive callers opt into `ShutdownPolicy::Now`, and reuses one internal teardown path with zero lock overhead. |
| **Separate `Producer` handle** | (1) Submission only via `Executor` (`&mut self` or `&self`)<br>(2) Dedicated `Clone`-able `Producer` struct + `Executor` delegation<br>(3) Dedicated `Clone`-able `Producer` struct (submission exclusively via `Producer`) | **Dedicated `Clone`-able `Producer` struct (exclusive submission surface)** | Matches the three-entity conceptual model (`Producer` → `Queue` → `Worker`), gives one clear submission path without duplicating API methods across `Executor` and `Producer`, and allows freely cloning handles across threads without leaking shutdown ownership. |
| **Construction validation** | (1) Infallible `usize` (allows `0`)<br>(2) `NonZeroUsize` parameters<br>(3) `usize` returning `Result<Self, ConfigError>` | **`usize` → `Result<Self, ConfigError>`** | Eliminates v1's `u8` overflow and invalid zero-worker/zero-capacity states while keeping call sites cleaner than `NonZeroUsize::new(...).unwrap()`. |
| **Submission error granularity** | (1) Single unified `SubmitError` across all 3 methods<br>(2) Per-method enums (`SubmitError`, `TrySubmitError`, `SubmitTimeoutError`) | **Per-method error enums** | Mirrors `std::sync::mpsc` (`SendError` / `TrySendError`) and makes impossible error variants unrepresentable at each call site. |

---

## 8. Testing & Verification Strategy

Concurrency tests will rely on deterministic synchronisation primitives (`Barrier`, channels, and atomics) rather than arbitrary sleeps, and will live primarily as integration tests under `tests/` to verify the public API surface as an external consumer.

### Concurrency & Functional Tests

- **Verified execution & FIFO ordering:** With a single worker and a queued backlog, confirm every submitted task actually runs and completes in FIFO order.
- **Proof of true parallelism:** Submit `N` tasks to `N` workers that synchronise on an `N`-party `Barrier`, proving workers execute concurrently outside the queue lock.
- **Multi-producer concurrency:** Spawn multiple producer threads using cloned `Producer` handles to submit tasks concurrently; verify every task executes exactly once and delivers its expected typed return value.
- **Fire-and-forget / dropped handles:** Drop a `TaskHandle<R>` before its task completes and verify the worker still executes cleanly without panicking or blocking.
- **Backpressure modes:**
  - `try_submit`: With workers pinned and the queue at capacity, confirm immediate `Err(TrySubmitError::QueueFull)` rejection and successful submission once a slot frees.
  - `submit`: Confirm a producer blocks when the queue is full and unblocks cleanly once a worker pops a task.
  - `submit_timeout`: Confirm `Err(SubmitTimeoutError::TimedOut)` when the queue stays full past the deadline, and success when capacity opens before the deadline.
- **Shutdown modes:**
  - *Idle shutdown:* Shutting down immediately with zero submitted tasks (all workers waiting on `not_empty`) exits cleanly without lost wakeups.
  - *Drain shutdown:* All queued tasks run to completion and fulfil their `TaskHandle<R>`s with `Ok(value)`.
  - *Stop (started-only) shutdown:* In-flight tasks finish with `Ok(value)`, while unstarted queued tasks do not execute and immediately resolve their handles with `Err(TaskError::Cancelled)`.

### Failure & Edge-Case Tests

- **Boundary & invalid configurations:** Exercise minimum valid bounds (`1` worker, queue capacity `1`), and verify invalid bounds (`0` workers or `0` capacity) are prevented at construction.
- **Panic isolation & zero pool shrinkage:** Submit more panicking tasks than the total number of workers, then submit healthy tasks afterwards—verify workers survive, pool capacity does not degrade, and only the panicking tasks' handles receive `Err(TaskError::Panicked)`.
- **Panicking `Drop` on cancelled tasks:** Cancel a queued task whose captured state panics on `Drop` during stop-shutdown; verify the queue mutex is not poisoned and shutdown completes cleanly.
- **Unblocking producers on shutdown:** With producer threads actively blocked inside `submit` and `submit_timeout` on a full queue, trigger shutdown and confirm all blocked producers wake immediately with `Err(SubmitError::ShuttingDown)` / `Err(SubmitTimeoutError::ShuttingDown)` instead of deadlocking.
- **Post-shutdown submission:** Confirm submissions through cloned `Producer` handles after shutdown begins (or finishes) return the corresponding `ShuttingDown` error variant.
- **RAII `Drop` safety:** Drop an `Executor` without explicit shutdown (including during an unwind/early return) and confirm worker threads terminate and join cleanly, verifying both the default `ShutdownPolicy::Drain` and configured `ShutdownPolicy::Now` behaviours.
- **High-contention stress test:** Run many producers against many workers over a very small queue capacity (e.g., `2–4`) mixing `try_submit`, `submit`, `submit_timeout`, and occasional panicking tasks to surface subtle races or missed condition-variable notifications.
