//! Cloneable producer handles for submitting tasks to an executor.
//!
//! # Responsibilities
//! - `Producer`: Public, `Clone`-able handle holding an `Arc` reference to the
//!   shared `BoundedQueue`. Minted by [`Executor::producer`](crate::Executor::producer)
//!   and freely shareable across caller threads to submit work concurrently
//!   without granting shutdown authority.
//!
//! # Lifecycle & Data Flow
//! Callers obtain a `Producer` from an [`Executor`](crate::Executor) and clone
//! it across any number of submitting threads. Each submission method
//! (`submit`, `try_submit`, `submit_timeout`) calls `Task::new` to mint a linked
//! `(Task, TaskHandle<R>)` pair, delegates enqueueing to `BoundedQueue` under
//! the chosen backpressure strategy, and returns the `TaskHandle<R>` on success.
//! Once the owning `Executor` initiates shutdown, any surviving `Producer`
//! handles safely reject further submissions with `ShuttingDown`.

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use crate::error::{SubmitError, SubmitTimeoutError, TrySubmitError};
use crate::queue::BoundedQueue;
use crate::task::{Task, TaskHandle};

/// A cloneable handle for submitting tasks into an [`Executor`](crate::Executor)'s
/// bounded queue.
///
/// Obtained via [`Executor::producer`](crate::Executor::producer).
///
/// # Design Notes
/// - `Producer` is deliberately separated from [`Executor`](crate::Executor) so
///   arbitrary caller threads can clone handles and submit tasks concurrently via
///   `&self`, while lifecycle shutdown remains strictly single-owner on `Executor`.
/// - Cloning a `Producer` is cheap: it only increments the internal `Arc`
///   reference count pointing to the shared bounded queue.
///
/// # Lifecycle
/// - A `Producer` may outlive or remain held after its owning `Executor` begins
///   shutting down; subsequent submissions immediately return the corresponding
///   `ShuttingDown` error variant.
///
/// # Examples
/// ```
/// use std::thread;
/// use std::time::Duration;
/// use concurrent_task_executor::Executor;
///
/// let executor = Executor::new(2, 8)?;
/// let producer = executor.producer();
///
/// let worker_producer = producer.clone();
/// let thread_handle = thread::spawn(move || {
///     worker_producer.submit(|| 10).unwrap().join().unwrap()
/// });
///
/// let h1 = producer.try_submit(|| 20)?;
/// let h2 = producer.submit_timeout(|| 30, Duration::from_millis(100))?;
///
/// assert_eq!(thread_handle.join().unwrap() + h1.join()? + h2.join()?, 60);
/// executor.shutdown_drain();
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
#[derive(Clone)]
pub struct Producer {
    bounded_queue: Arc<BoundedQueue>,
}

impl Producer {
    /// Creates a new `Producer` bound to the given shared `BoundedQueue`.
    pub(crate) fn new(bounded_queue: Arc<BoundedQueue>) -> Self {
        Self { bounded_queue }
    }

    /// Submits a task to the queue, blocking while the queue is full until
    /// capacity opens or the executor begins shutting down.
    ///
    /// # Type Bounds
    /// - `F`: `FnOnce() -> R` because each task runs at most once; `Send`
    ///   because ownership moves to a worker thread; `'static` because the
    ///   closure cannot borrow non-`'static` stack references.
    /// - `R`: `Send` because the result travels back to the caller over a
    ///   channel; `'static` because the channel sender is captured inside the
    ///   `'static` boxed task.
    ///
    /// # Errors
    /// - [`SubmitError::ShuttingDown`]: The executor began shutting down before
    ///   the task could be enqueued.
    ///
    /// # Deadlock Warning
    /// Calling blocking `submit` from a task executing inside the same
    /// executor's worker pool can deadlock if the queue is full and all workers
    /// wait on themselves to drain it. Nested submissions from worker threads
    /// should use [`Producer::try_submit`] or [`Producer::submit_timeout`].
    pub fn submit<F, R>(&self, f: F) -> Result<TaskHandle<R>, SubmitError>
    where
        F: FnOnce() -> R + Send + 'static,
        R: Send + 'static,
    {
        let (task, handle) = Task::new(f);
        self.bounded_queue.submit_task(task)?;
        Ok(handle)
    }

    /// Attempts to submit a task immediately without blocking.
    ///
    /// # Type Bounds
    /// - `F`: `FnOnce() -> R + Send + 'static` (see [`Producer::submit`]).
    /// - `R`: `Send + 'static` (see [`Producer::submit`]).
    ///
    /// # Errors
    /// - [`TrySubmitError::QueueFull`]: The bounded queue is currently at
    ///   capacity.
    /// - [`TrySubmitError::ShuttingDown`]: The executor is shutting down and
    ///   no longer accepts new tasks.
    pub fn try_submit<F, R>(&self, f: F) -> Result<TaskHandle<R>, TrySubmitError>
    where
        F: FnOnce() -> R + Send + 'static,
        R: Send + 'static,
    {
        let (task, handle) = Task::new(f);
        self.bounded_queue.try_submit_task(task)?;
        Ok(handle)
    }

    /// Submits a task, blocking until capacity opens, `timeout` elapses, or
    /// the executor begins shutting down.
    ///
    /// # Type Bounds
    /// - `F`: `FnOnce() -> R + Send + 'static` (see [`Producer::submit`]).
    /// - `R`: `Send + 'static` (see [`Producer::submit`]).
    ///
    /// # Errors
    /// - [`SubmitTimeoutError::TimedOut`]: The deadline expired while the queue
    ///   remained full.
    /// - [`SubmitTimeoutError::ShuttingDown`]: The executor began shutting down
    ///   before the task could be enqueued.
    pub fn submit_timeout<F, R>(
        &self,
        f: F,
        timeout: Duration,
    ) -> Result<TaskHandle<R>, SubmitTimeoutError>
    where
        F: FnOnce() -> R + Send + 'static,
        R: Send + 'static,
    {
        let (task, handle) = Task::new(f);
        self.bounded_queue.submit_task_timeout(task, timeout)?;
        Ok(handle)
    }

    /// Returns a point-in-time snapshot of the number of tasks currently queued.
    ///
    /// Under concurrent producer and worker activity, the queue length may
    /// change immediately after this method returns.
    pub fn queue_len(&self) -> usize {
        self.bounded_queue.len()
    }

    /// Returns the fixed maximum number of tasks the bounded queue can hold.
    pub fn queue_capacity(&self) -> usize {
        self.bounded_queue.capacity()
    }
}

impl fmt::Debug for Producer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Producer")
            .field("queue_capacity", &self.queue_capacity())
            .finish_non_exhaustive()
    }
}
