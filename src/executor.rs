//! Bounded thread-pool executor, worker lifecycle management, and shutdown policies.
//!
//! # Responsibilities
//! - `Executor`: Public, single-owner handle that allocates the shared
//!   `BoundedQueue`, spawns and owns the fixed pool of OS worker threads, mints
//!   [`Producer`] handles, and controls graceful or immediate shutdown.
//! - `ShutdownPolicy`: Public enum selecting whether dropping an `Executor`
//!   drains queued tasks (`Drain`) or cancels unstarted queued tasks immediately
//!   (`Now`).
//!
//! # Lifecycle & Data Flow
//! `Executor::new` validates pool and queue bounds, creates a shared
//! `Arc<BoundedQueue>`, and spawns `num_workers` OS threads looping on
//! `BoundedQueue::withdraw_task`. Callers mint one or more `Clone`-able
//! [`Producer`] handles via [`Executor::producer`] to submit tasks concurrently.
//! Shutdown runs either explicitly via [`Executor::shutdown_drain`] or
//! [`Executor::shutdown_now`], or automatically in `Drop` using `drop_policy`,
//! transitioning the queue state and joining every worker thread before return.

use std::fmt;
use std::sync::Arc;
use std::{thread, thread::JoinHandle};

use crate::error::ConfigError;
use crate::producer::Producer;
use crate::queue::BoundedQueue;

/// Policy controlling how an [`Executor`] shuts down when dropped without an
/// explicit shutdown call.
///
/// Defaults to [`ShutdownPolicy::Drain`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ShutdownPolicy {
    /// Reject new submissions, execute all already-queued tasks to completion,
    /// and join all worker threads.
    #[default]
    Drain,
    /// Reject new submissions, cancel all unstarted queued tasks (resolving
    /// their [`TaskHandle`](crate::TaskHandle)s with
    /// [`TaskError::Cancelled`](crate::TaskError::Cancelled)), allow in-flight
    /// tasks to finish, and join all worker threads.
    Now,
}

/// Top-level owner of a bounded FIFO queue and fixed pool of OS worker threads.
///
/// # Design Notes
/// - `Executor` is intentionally not `Clone` so shutdown authority remains
///   strictly single-owner and deterministic. Use [`Executor::producer`] to
///   mint `Clone`-able [`Producer`] handles for concurrent submission across
///   caller threads.
///
/// # Lifecycle
/// - Call [`Executor::shutdown_drain`] or [`Executor::shutdown_now`] to shut
///   down explicitly with a chosen policy.
/// - If dropped without an explicit shutdown call (for example, on early `?`
///   return or stack unwinding), `Drop` automatically runs the configured
///   [`ShutdownPolicy`] (defaulting to [`ShutdownPolicy::Drain`]) and joins all
///   worker threads.
pub struct Executor {
    drop_policy: ShutdownPolicy,
    worker_handles: Vec<JoinHandle<()>>,
    bounded_queue: Arc<BoundedQueue>,
}

impl Executor {
    /// Creates a new `Executor` with `num_workers` OS worker threads and a
    /// bounded queue capable of holding `max_queue_size` tasks.
    ///
    /// The default `Drop` shutdown policy is [`ShutdownPolicy::Drain`].
    ///
    /// # Errors
    /// - [`ConfigError::ZeroWorkers`]: `num_workers` is `0`.
    /// - [`ConfigError::ZeroQueueCapacity`]: `max_queue_size` is `0`.
    pub fn new(num_workers: usize, max_queue_size: usize) -> Result<Self, ConfigError> {
        if num_workers == 0 {
            return Err(ConfigError::ZeroWorkers);
        }
        if max_queue_size == 0 {
            return Err(ConfigError::ZeroQueueCapacity);
        }

        let bounded_queue = Arc::new(BoundedQueue::new(max_queue_size));

        let mut worker_handles = Vec::with_capacity(num_workers);
        for _ in 0..num_workers {
            let thread_bounded_queue = bounded_queue.clone();
            worker_handles.push(thread::spawn(move || {
                // Pull and execute tasks outside the queue lock until shutdown
                // signals exit by returning `None`.
                while let Some(task) = thread_bounded_queue.withdraw_task() {
                    task.run();
                }
            }));
        }

        Ok(Self {
            drop_policy: ShutdownPolicy::Drain,
            worker_handles,
            bounded_queue,
        })
    }

    /// Configures the [`ShutdownPolicy`] used if this `Executor` is dropped
    /// without an explicit shutdown call, returning `self` for builder-style
    /// chaining.
    #[must_use]
    pub fn with_drop_policy(mut self, policy: ShutdownPolicy) -> Self {
        self.drop_policy = policy;
        self
    }

    /// Updates the [`ShutdownPolicy`] used if this `Executor` is dropped
    /// without an explicit shutdown call.
    pub fn set_drop_policy(&mut self, policy: ShutdownPolicy) {
        self.drop_policy = policy;
    }

    /// Mints a new `Clone`-able [`Producer`] handle linked to this executor's
    /// bounded queue.
    #[must_use]
    pub fn producer(&self) -> Producer {
        Producer::new(self.bounded_queue.clone())
    }

    /// Returns the number of worker threads currently owned by this executor.
    pub fn worker_count(&self) -> usize {
        self.worker_handles.len()
    }

    /// Returns a point-in-time snapshot of the number of tasks waiting in the
    /// bounded queue.
    pub fn queue_len(&self) -> usize {
        self.bounded_queue.len()
    }

    /// Returns the fixed maximum number of tasks the bounded queue can hold.
    pub fn queue_capacity(&self) -> usize {
        self.bounded_queue.capacity()
    }

    /// Shuts down the executor gracefully, running all already-queued tasks to
    /// completion before joining every worker thread.
    ///
    /// Takes `self` by value to consume ownership and prevent further lifecycle
    /// operations. Any producers blocked on submission wake immediately with
    /// `ShuttingDown`.
    pub fn shutdown_drain(mut self) {
        self.shutdown_inner(ShutdownPolicy::Drain);
    }

    /// Shuts down the executor immediately, cancelling all unstarted queued
    /// tasks while allowing already-started in-flight tasks to finish before
    /// joining every worker thread.
    ///
    /// Takes `self` by value to consume ownership. Cancelled tasks resolve
    /// their [`TaskHandle`](crate::TaskHandle)s with
    /// [`TaskError::Cancelled`](crate::TaskError::Cancelled), and blocked
    /// producers wake immediately with `ShuttingDown`.
    pub fn shutdown_now(mut self) {
        self.shutdown_inner(ShutdownPolicy::Now);
    }

    /// Shared teardown path invoked by `shutdown_drain`, `shutdown_now`, and
    /// `Drop`.
    fn shutdown_inner(&mut self, policy: ShutdownPolicy) {
        // Idempotency guard: if an explicit shutdown already drained and joined
        // all workers, `Drop` observes an empty list and becomes a no-op.
        if self.worker_handles.is_empty() {
            return;
        }

        // State-transition errors are unreachable here because `worker_handles`
        // is non-empty only before the single shutdown transition runs.
        match policy {
            ShutdownPolicy::Drain => {
                let result = self.bounded_queue.set_shutdown_drain();
                debug_assert!(result.is_ok());
            }
            ShutdownPolicy::Now => {
                let result = self.bounded_queue.set_shutdown_now();
                debug_assert!(result.is_ok());
            }
        }

        // Drain and join every worker handle unconditionally so teardown always
        // completes even if a worker exited unexpectedly.
        while let Some(handle) = self.worker_handles.pop() {
            let _ = handle.join();
        }
    }
}

// Automatically executes the configured `drop_policy` if the `Executor` is
// dropped without calling `shutdown_drain` or `shutdown_now`; no-op if explicit
// shutdown already ran.
impl Drop for Executor {
    fn drop(&mut self) {
        self.shutdown_inner(self.drop_policy);
    }
}

impl fmt::Debug for Executor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Executor")
            .field("worker_count", &self.worker_count())
            .field("queue_capacity", &self.queue_capacity())
            .field("drop_policy", &self.drop_policy)
            .finish_non_exhaustive()
    }
}
