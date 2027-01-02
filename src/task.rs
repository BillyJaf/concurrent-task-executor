//! Type-erased executable tasks and typed completion handles.
//!
//! # Responsibilities
//! - `Task`: Internal, non-generic wrapper around a caller's closure and the
//!   sending half of its oneshot channel. Created by `Producer`, stored in
//!   `BoundedQueue`, and executed by a worker thread.
//! - `TaskHandle<R>`: Public, typed handle holding the receiving half of the
//!   channel so callers can block for the task's outcome.
//!
//! # Lifecycle & Data Flow
//! A caller submits `F: FnOnce() -> R` to a `Producer`, which calls `Task::new`
//! to mint a linked `(Task, TaskHandle<R>)` pair. The `Task` is enqueued and
//! eventually run on a worker thread, sending `Ok(R)` or `Err(TaskError::Panicked)`
//! back through the channel. If the `Task` is dropped before running (e.g., during
//! immediate shutdown), the sender drops and `TaskHandle::join` observes
//! `Err(TaskError::Cancelled)`.

use std::fmt;
use std::mem;
use std::panic;
use std::sync::mpsc;

use crate::error::TaskError;

/// Executes `f`, swallowing any unwinding panic — including a secondary panic
/// raised while dropping the resulting panic payload.
fn run_isolated<F: FnOnce()>(f: F) {
    if let Err(payload) = panic::catch_unwind(panic::AssertUnwindSafe(f))
        && let Err(nested) = panic::catch_unwind(panic::AssertUnwindSafe(move || {
            drop(payload);
        }))
    {
        // Even dropping the panic payload panicked (e.g. a custom payload whose
        // `Drop` panics with another panicking-`Drop` type or reproduces itself).
        // Leak the nested payload rather than letting a panic escape or looping
        // indefinitely.
        mem::forget(nested);
    }
}

/// Drops `value` while isolating any panic raised by its `Drop` implementation
/// (or by dropping a custom panic payload it emits).
fn drop_isolated<T>(value: T) {
    run_isolated(move || drop(value));
}

/// A unit of work submitted to the queue for execution by a worker.
///
/// # Design Notes
/// - `Task` is non-generic because tasks are stored together in a single queue:
///   every entry must have one fixed size and concrete type, even when submitted
///   closures capture different data and return different types.
/// - The inner closure is `FnOnce()` because each task runs at most once, `Send`
///   because ownership moves from the producer through the queue to a worker thread,
///   and `'static` because it cannot borrow non-`'static` references that could
///   dangle before execution.
pub(crate) struct Task {
    job: Box<dyn FnOnce() + Send + 'static>,
}

impl Task {
    /// Creates a `Task` paired with its corresponding `TaskHandle<R>`.
    ///
    /// # Type Bounds
    /// - `F`: `FnOnce() -> R` because the closure executes at most once; `Send`
    ///   because it moves from the producer through the queue to a worker thread;
    ///   `'static` because it must own its captures (or hold only `'static`
    ///   references) so nothing can dangle before execution.
    /// - `R`: `Send` because the return value travels over a channel from the
    ///   worker back to the caller; `'static` because the channel's `sender` is
    ///   captured inside the `'static` boxed closure and `R` cannot borrow
    ///   short-lived stack data across threads.
    ///
    /// # Returns
    /// - `Self`: The type-erased `Task` to enqueue for a worker.
    /// - `TaskHandle<R>`: The handle holding the channel receiver so the caller
    ///   can await the task's outcome.
    pub(crate) fn new<F, R>(f: F) -> (Self, TaskHandle<R>)
    where
        F: FnOnce() -> R + Send + 'static,
        R: Send + 'static,
    {
        // `sync_channel(1)` bounds the channel to the single outcome message
        // while letting the worker send without blocking before `join` is called.
        let (sender, receiver) = mpsc::sync_channel(1);
        let job = Box::new(move || {
            // Isolate panics inside `catch_unwind` so a panicking task never terminates
            // its worker thread. `AssertUnwindSafe` is required because arbitrary user
            // closures `F` are not constrained to implement `UnwindSafe`.
            let outcome = match panic::catch_unwind(panic::AssertUnwindSafe(f)) {
                Ok(value) => Ok(value),
                Err(payload) => {
                    // Drop the panic payload inside panic isolation before sending
                    // `Err(TaskError::Panicked)` so a panicking custom payload `Drop`
                    // cannot kill the worker, skip sending (misreporting `Cancelled`),
                    // or outlive `TaskHandle::join`.
                    drop_isolated(payload);
                    Err(TaskError::Panicked)
                }
            };

            // `send` only fails if the `TaskHandle` was dropped (fire-and-forget).
            // Isolate both `sender`'s drop (in case the receiver dropped concurrently)
            // and any rejected `SendError(Ok(value))` so a panicking `R::drop` can
            // never unwind out of the worker thread.
            run_isolated(move || {
                let send_result = sender.send(outcome);
                drop(sender);
                drop(send_result);
            });
        });
        (Self { job }, TaskHandle { receiver })
    }

    /// Runs the `Task` and delivers its outcome to the paired `TaskHandle`.
    ///
    /// Takes `self` by value so a `Task` can only be executed once. Any unwinding
    /// panic inside the user closure, a custom panic payload's `Drop`, or a
    /// discarded return value's `Drop` is caught and isolated rather than
    /// escaping to the worker thread.
    pub(crate) fn run(self) {
        (self.job)();
    }

    /// Drops the `Task` while isolating any panic raised by its captured state's
    /// `Drop` implementation.
    ///
    /// Called on queue rejection and immediate-shutdown cancellation paths (after
    /// releasing the queue mutex) so a panicking user `Drop` cannot unwind into
    /// queue teardown or abort remaining cancellations. Dropping the inner boxed
    /// closure also drops the channel's sender, resolving the paired
    /// [`TaskHandle::join`] with [`TaskError::Cancelled`].
    pub(crate) fn safe_drop(self) {
        // Isolate panics during drop because arbitrary user captures inside
        // `self.job` are not constrained against panicking in `Drop`.
        drop_isolated(self);
    }
}

/// A handle to a submitted task's eventual outcome.
///
/// Returned by task submission methods on [`Producer`](crate::Producer).
///
/// # Lifecycle
/// - Call [`TaskHandle::join`] to block the current thread until the task
///   completes and retrieve its `Result<R, TaskError>`.
/// - Dropping a `TaskHandle<R>` without calling `join` detaches the caller
///   (fire-and-forget): the task still runs normally, and its output is
///   silently discarded when finished.
///
/// # Examples
/// ```
/// use concurrent_task_executor::{Executor, TaskError};
///
/// let executor = Executor::new(2, 4)?;
/// let producer = executor.producer();
///
/// let ok_handle = producer.submit(|| 6 * 7)?;
/// assert_eq!(ok_handle.join(), Ok(42));
///
/// let panic_handle = producer.submit(|| -> usize { panic!("boom") })?;
/// assert_eq!(panic_handle.join(), Err(TaskError::Panicked));
///
/// // Dropping a handle without calling `join` runs the task fire-and-forget.
/// producer.submit(|| 1 + 1)?;
///
/// executor.shutdown_drain();
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
pub struct TaskHandle<R> {
    receiver: mpsc::Receiver<Result<R, TaskError>>,
}

impl<R> TaskHandle<R> {
    /// Blocks the current thread until the task finishes and returns its outcome.
    ///
    /// Consumes `self` by value so a task's owned output `R` can only be
    /// retrieved once.
    ///
    /// # Errors
    /// - [`TaskError::Panicked`]: The task panicked during execution.
    /// - [`TaskError::Cancelled`]: The task was discarded from the queue before
    ///   starting (for example, during immediate shutdown).
    pub fn join(self) -> Result<R, TaskError> {
        self.receiver.recv().unwrap_or(Err(TaskError::Cancelled))
    }
}

// Implemented manually instead of `#[derive(Debug)]` to avoid an unnecessary
// `R: Debug` bound and to keep the internal `receiver` field opaque.
impl<R> fmt::Debug for TaskHandle<R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TaskHandle").finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };

    use super::*;

    struct PanickingDrop;

    impl Drop for PanickingDrop {
        fn drop(&mut self) {
            panic!("intentional panic during Drop");
        }
    }

    struct RecursivePanickingDrop;

    impl Drop for RecursivePanickingDrop {
        fn drop(&mut self) {
            panic::panic_any(RecursivePanickingDrop);
        }
    }

    // Verifies that running a `Task` delivers `Ok(value)` to its paired
    // `TaskHandle::join`.
    #[test]
    fn run_delivers_ok_outcome_to_handle() {
        let (int_task, int_handle) = Task::new(|| 42_usize);
        int_task.run();
        assert_eq!(int_handle.join(), Ok(42));

        let (string_task, string_handle) = Task::new(|| String::from("completed"));
        string_task.run();
        assert_eq!(string_handle.join(), Ok(String::from("completed")));
    }

    // Verifies that a panicking closure inside `Task::run` is caught rather
    // than unwinding out of `run`, and delivers `Err(TaskError::Panicked)` to
    // the paired `TaskHandle`.
    #[test]
    fn run_catches_panic_and_delivers_panicked_error() {
        let (task, handle) = Task::new(|| -> usize {
            panic!("intentional task panic");
        });

        task.run();
        assert_eq!(handle.join(), Err(TaskError::Panicked));
    }

    // Verifies that dropping `TaskHandle` before calling `Task::run` allows the
    // task to execute cleanly and silently ignores the closed-channel send error.
    #[test]
    fn run_with_dropped_handle_ignores_send_error() {
        let executed = Arc::new(AtomicBool::new(false));
        let executed_in_task = Arc::clone(&executed);

        let (task, handle) = Task::new(move || {
            executed_in_task.store(true, Ordering::Release);
            99_usize
        });

        drop(handle);
        task.run();

        assert!(executed.load(Ordering::Acquire));
    }

    // Verifies that dropping an unrun `Task` closes the channel sender so
    // `TaskHandle::join` returns `Err(TaskError::Cancelled)`.
    #[test]
    fn dropping_unrun_task_resolves_handle_with_cancelled() {
        let executed = Arc::new(AtomicBool::new(false));
        let executed_in_task = Arc::clone(&executed);

        let (task, handle) = Task::new(move || {
            executed_in_task.store(true, Ordering::Release);
            7_usize
        });

        drop(task);

        assert_eq!(handle.join(), Err(TaskError::Cancelled));
        assert!(!executed.load(Ordering::Acquire));
    }

    // Verifies that `Task::safe_drop` swallows a panic raised by a captured
    // value's `Drop` implementation without unwinding and still resolves the
    // paired `TaskHandle` with `Err(TaskError::Cancelled)`.
    #[test]
    fn safe_drop_swallows_panicking_capture_drop_and_cancels_handle() {
        let guard = PanickingDrop;
        let (task, handle) = Task::new(move || drop(guard));

        task.safe_drop();
        assert_eq!(handle.join(), Err(TaskError::Cancelled));
    }

    // Verifies that dropping `TaskHandle` before `Task::run` isolates a panic
    // from dropping the rejected `SendError(Ok(value))` rather than unwinding
    // out of `run`.
    #[test]
    fn run_with_dropped_handle_isolates_panicking_return_value_drop() {
        let (task, handle) = Task::new(|| PanickingDrop);

        drop(handle);
        task.run();
    }

    // Verifies that panicking with a custom payload whose `Drop` also panics
    // does not unwind out of `Task::run` and still delivers
    // `Err(TaskError::Panicked)` rather than `Err(TaskError::Cancelled)`.
    #[test]
    fn run_isolates_panicking_panic_payload_drop_and_delivers_panicked_error() {
        let (task, handle) = Task::new(|| -> usize {
            panic::panic_any(PanickingDrop);
        });

        task.run();
        assert_eq!(handle.join(), Err(TaskError::Panicked));
    }

    // Verifies that a self-reproducing panicking `Drop` (a `Drop` that panics
    // with another panicking-`Drop` payload) is isolated without unwinding or
    // looping indefinitely across detached return values, panic payloads, and
    // `Task::safe_drop`.
    #[test]
    fn isolates_recursively_panicking_drop_across_all_paths() {
        let (detached_task, detached_handle) = Task::new(|| RecursivePanickingDrop);
        drop(detached_handle);
        detached_task.run();

        let (panic_task, panic_handle) = Task::new(|| -> usize {
            panic::panic_any(RecursivePanickingDrop);
        });
        panic_task.run();
        assert_eq!(panic_handle.join(), Err(TaskError::Panicked));

        let guard = RecursivePanickingDrop;
        let (cancelled_task, cancelled_handle) = Task::new(move || drop(guard));
        cancelled_task.safe_drop();
        assert_eq!(cancelled_handle.join(), Err(TaskError::Cancelled));
    }
}
