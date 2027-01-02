//! Synchronised bounded FIFO task queue and executor lifecycle state machine.
//!
//! # Responsibilities
//! - `LifecycleState`: Internal state machine (`Running`, `Draining`, `Stopping`)
//!   stored inside the queue mutex so invalid shutdown combinations are
//!   unrepresentable and state transitions cannot race with condition-variable waits.
//! - `Queue`: Unsynchronised inner state pairing the FIFO `VecDeque<Task>` buffer
//!   with the active `LifecycleState`.
//! - `BoundedQueue`: Shared thread-safe coordination boundary wrapping
//!   `Mutex<Queue>` and two condition variables (`not_empty` for workers and
//!   `not_full` for producers).
//!
//! # Lifecycle & Data Flow
//! Producers enqueue tasks through `submit_task`, `try_submit_task`, or
//! `submit_task_timeout` and notify a waiting worker via `not_empty`. Worker
//! threads dequeue tasks through `withdraw_task` and notify a waiting producer
//! via `not_full`. When the owning `Executor` initiates shutdown via
//! `set_shutdown_drain` or `set_shutdown_now`, `LifecycleState` transitions under
//! the mutex and both condition variables broadcast (`notify_all`) so neither idle
//! workers nor blocked producers can be stranded. Rejected or cancelled `Task`s
//! are always dropped outside the mutex via `Task::safe_drop` so panicking user
//! `Drop` implementations cannot poison the queue lock.

use std::collections::VecDeque;
use std::mem::take;
use std::sync::{Condvar, Mutex};
use std::time::{Duration, Instant};

use crate::error::{ShutdownError, SubmitError, SubmitTimeoutError, TrySubmitError};
use crate::task::Task;

/// Lifecycle state of the bounded queue, guarded by `BoundedQueue`'s mutex.
///
/// # Design Notes
/// - Storing `LifecycleState` inside the same `Mutex<Queue>` as the task buffer
///   ensures every predicate check and state transition is atomic with respect to
///   `Condvar::wait`, preventing lost shutdown wakeups.
/// - Modelling the lifecycle as a single 3-variant enum makes invalid flag
///   combinations unrepresentable.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LifecycleState {
    /// Normal operation: accepts submissions and wakes workers when tasks arrive.
    Running,
    /// Graceful shutdown: rejects new submissions while workers finish all
    /// already-queued tasks before exiting.
    Draining,
    /// Immediate shutdown: rejects new submissions, discards unstarted queued
    /// tasks, and signals workers to exit after any in-flight task finishes.
    Stopping,
}

/// Internal failure returned by `Queue::try_push`, returning ownership of the
/// rejected `Task`.
///
/// # Design Notes
/// Returning the `Task` lets `BoundedQueue` either retry after waiting on
/// `not_full` or call `Task::safe_drop` after dropping the `MutexGuard`, keeping
/// arbitrary user `Drop` code outside the lock's critical section.
enum QueuePushError {
    /// The queue is currently at capacity.
    Full(Task),
    /// The queue is in `Draining` or `Stopping` and no longer accepts tasks.
    ShuttingDown(Task),
}

/// Internal reason `Queue::try_pop` could not yield a `Task`.
enum QueuePopError {
    /// The queue is `Running` with no queued tasks; the worker should wait.
    Empty,
    /// The queue is `Draining` and all remaining tasks have been consumed; the
    /// worker should exit.
    Drained,
    /// The queue is `Stopping`; the worker should exit immediately.
    Stopping,
}

/// Unsynchronised inner queue state protected by `BoundedQueue`'s `Mutex`.
struct Queue {
    lifecycle: LifecycleState,
    tasks: VecDeque<Task>,
}

impl Queue {
    /// Creates an empty `Queue` in the `Running` state with pre-allocated buffer
    /// capacity.
    fn new(capacity: usize) -> Self {
        Self {
            lifecycle: LifecycleState::Running,
            tasks: VecDeque::with_capacity(capacity),
        }
    }

    /// Returns the number of tasks currently buffered in the queue.
    fn len(&self) -> usize {
        self.tasks.len()
    }

    /// Attempts to push `task` to the back of the FIFO queue if running and below
    /// `capacity`.
    ///
    /// # Errors
    /// - `QueuePushError::ShuttingDown`: The queue is no longer `Running`.
    /// - `QueuePushError::Full`: The queue already holds `capacity` tasks.
    fn try_push(&mut self, task: Task, capacity: usize) -> Result<(), QueuePushError> {
        if self.lifecycle != LifecycleState::Running {
            Err(QueuePushError::ShuttingDown(task))
        } else if self.tasks.len() == capacity {
            Err(QueuePushError::Full(task))
        } else {
            self.tasks.push_back(task);
            Ok(())
        }
    }

    /// Attempts to pop the oldest `Task` from the front of the FIFO queue.
    ///
    /// # Errors
    /// - `QueuePopError::Stopping`: Immediate shutdown is active.
    /// - `QueuePopError::Drained`: Drain shutdown is active and no tasks remain.
    /// - `QueuePopError::Empty`: The queue is `Running` and currently empty.
    fn try_pop(&mut self) -> Result<Task, QueuePopError> {
        if self.lifecycle == LifecycleState::Stopping {
            return Err(QueuePopError::Stopping);
        }

        match self.tasks.pop_front() {
            None => {
                if self.lifecycle == LifecycleState::Draining {
                    Err(QueuePopError::Drained)
                } else {
                    Err(QueuePopError::Empty)
                }
            }
            Some(task) => Ok(task),
        }
    }

    /// Extracts all queued tasks, leaving the internal buffer empty.
    ///
    /// Used during immediate shutdown so extracted tasks can be cancelled with
    /// `Task::safe_drop` after releasing the mutex.
    fn take_all(&mut self) -> VecDeque<Task> {
        take(&mut self.tasks)
    }

    /// Transitions the queue from `Running` into `next_state`.
    ///
    /// # Errors
    /// - [`ShutdownError::AlreadyDraining`]: The queue is already `Draining`.
    /// - [`ShutdownError::AlreadyClosed`]: The queue is already `Stopping`.
    fn set_lifecycle(&mut self, next_state: LifecycleState) -> Result<(), ShutdownError> {
        match self.lifecycle {
            LifecycleState::Running => {
                self.lifecycle = next_state;
                Ok(())
            }
            LifecycleState::Draining => Err(ShutdownError::AlreadyDraining),
            LifecycleState::Stopping => Err(ShutdownError::AlreadyClosed),
        }
    }
}

/// Thread-safe bounded FIFO queue shared between producers and worker threads.
///
/// # Design Notes
/// - Separating `not_empty` (waited on by workers) and `not_full` (waited on by
///   blocked producers) ensures pushes wake only a worker and pops wake only a
///   producer, while shutdown broadcasts to both.
/// - `capacity` is immutable after construction and stored outside the `Mutex`
///   so `capacity()` is lock-free.
/// - The mutex guard is always released before calling `notify_one`/`notify_all`
///   or dropping rejected/cancelled tasks, minimising lock contention and
///   preventing mutex poisoning from user `Drop` panics.
pub(crate) struct BoundedQueue {
    queue: Mutex<Queue>,
    not_empty: Condvar,
    not_full: Condvar,
    capacity: usize,
}

impl BoundedQueue {
    /// Creates a new `BoundedQueue` capable of buffering up to `capacity` tasks.
    pub(crate) fn new(capacity: usize) -> Self {
        let queue = Mutex::new(Queue::new(capacity));
        let not_empty = Condvar::new();
        let not_full = Condvar::new();
        Self {
            queue,
            not_empty,
            not_full,
            capacity,
        }
    }

    /// Returns a point-in-time snapshot of the number of queued tasks.
    pub(crate) fn len(&self) -> usize {
        let queue = self.queue.lock().unwrap();
        queue.len()
    }

    /// Returns the fixed maximum number of tasks this queue can hold.
    pub(crate) fn capacity(&self) -> usize {
        self.capacity
    }

    /// Enqueues `task`, blocking on `not_full` while the queue is at capacity.
    ///
    /// # Errors
    /// - [`SubmitError::ShuttingDown`]: Shutdown began before or while waiting
    ///   for capacity; `task` is safely dropped outside the lock.
    pub(crate) fn submit_task(&self, mut task: Task) -> Result<(), SubmitError> {
        let mut queue = self.queue.lock().unwrap();
        loop {
            match queue.try_push(task, self.capacity) {
                Ok(()) => {
                    // Release the lock before notifying so the woken worker does
                    // not immediately block trying to acquire the mutex.
                    drop(queue);
                    self.not_empty.notify_one();
                    return Ok(());
                }
                Err(QueuePushError::ShuttingDown(rejected)) => {
                    // Drop the rejected task outside the lock so a panicking
                    // user `Drop` cannot poison `self.queue`.
                    drop(queue);
                    rejected.safe_drop();
                    return Err(SubmitError::ShuttingDown);
                }
                Err(QueuePushError::Full(returned)) => {
                    // Re-check both capacity and lifecycle state after waking to
                    // guard against spurious wakeups and concurrent shutdown.
                    task = returned;
                    queue = self.not_full.wait(queue).unwrap();
                }
            }
        }
    }

    /// Attempts to enqueue `task` without blocking.
    ///
    /// # Errors
    /// - [`TrySubmitError::QueueFull`]: The queue is currently at capacity; `task`
    ///   is safely dropped outside the lock.
    /// - [`TrySubmitError::ShuttingDown`]: The queue is shutting down; `task` is
    ///   safely dropped outside the lock.
    pub(crate) fn try_submit_task(&self, task: Task) -> Result<(), TrySubmitError> {
        let result;
        {
            let mut queue = self.queue.lock().unwrap();
            result = queue.try_push(task, self.capacity);
        }
        // `queue` is already dropped here so notification and `safe_drop` run
        // outside the mutex critical section.
        match result {
            Ok(()) => {
                self.not_empty.notify_one();
                Ok(())
            }
            Err(QueuePushError::ShuttingDown(rejected)) => {
                rejected.safe_drop();
                Err(TrySubmitError::ShuttingDown)
            }
            Err(QueuePushError::Full(rejected)) => {
                rejected.safe_drop();
                Err(TrySubmitError::QueueFull)
            }
        }
    }

    /// Enqueues `task`, blocking on `not_full` until capacity opens or `timeout`
    /// elapses.
    ///
    /// # Design Notes
    /// Computes an absolute `Instant` deadline once and recomputes remaining time
    /// on every wakeup so spurious wakeups cannot extend the total wait duration.
    /// If `Instant::now() + timeout` overflows, falls back to an unbounded wait.
    ///
    /// # Errors
    /// - [`SubmitTimeoutError::TimedOut`]: The deadline expired while the queue
    ///   remained full; `task` is safely dropped outside the lock.
    /// - [`SubmitTimeoutError::ShuttingDown`]: Shutdown began before or while
    ///   waiting; `task` is safely dropped outside the lock.
    pub(crate) fn submit_task_timeout(
        &self,
        mut task: Task,
        timeout: Duration,
    ) -> Result<(), SubmitTimeoutError> {
        let deadline = Instant::now().checked_add(timeout);
        let mut queue = self.queue.lock().unwrap();
        loop {
            match queue.try_push(task, self.capacity) {
                Ok(()) => {
                    drop(queue);
                    self.not_empty.notify_one();
                    return Ok(());
                }
                Err(QueuePushError::ShuttingDown(rejected)) => {
                    drop(queue);
                    rejected.safe_drop();
                    return Err(SubmitTimeoutError::ShuttingDown);
                }
                Err(QueuePushError::Full(returned)) => {
                    task = returned;
                    match deadline {
                        Some(deadline) => {
                            let remaining = deadline.saturating_duration_since(Instant::now());
                            if remaining.is_zero() {
                                drop(queue);
                                task.safe_drop();
                                return Err(SubmitTimeoutError::TimedOut);
                            }
                            queue = self.not_full.wait_timeout(queue, remaining).unwrap().0;
                        }
                        None => {
                            // `Instant::now() + timeout` overflowed; treat the
                            // unrepresentably far deadline as an unbounded wait.
                            queue = self.not_full.wait(queue).unwrap();
                        }
                    }
                }
            }
        }
    }

    /// Removes and returns the next FIFO `Task` for a worker thread, blocking on
    /// `not_empty` while the queue is empty and `Running`.
    ///
    /// # Returns
    /// - `Some(Task)`: The next task for the worker to execute outside the lock.
    /// - `None`: Shutdown has completed draining or immediate shutdown is active,
    ///   signalling the worker thread to exit.
    pub(crate) fn withdraw_task(&self) -> Option<Task> {
        let mut queue = self.queue.lock().unwrap();
        loop {
            match queue.try_pop() {
                Ok(task) => {
                    // Release the lock before waking a blocked producer so it can
                    // acquire the mutex without immediate contention.
                    drop(queue);
                    self.not_full.notify_one();
                    return Some(task);
                }
                Err(QueuePopError::Stopping | QueuePopError::Drained) => {
                    return None;
                }
                Err(QueuePopError::Empty) => {
                    // Loop guards against spurious wakeups and re-checks lifecycle.
                    queue = self.not_empty.wait(queue).unwrap();
                }
            }
        }
    }

    /// Transitions the queue to `Stopping`, broadcasts to all waiting workers and
    /// producers, and cancels every unstarted queued task outside the lock.
    ///
    /// # Errors
    /// - [`ShutdownError::AlreadyDraining`]: Shutdown was already initiated in
    ///   drain mode.
    /// - [`ShutdownError::AlreadyClosed`]: Shutdown was already initiated in
    ///   immediate-stop mode.
    pub(crate) fn set_shutdown_now(&self) -> Result<(), ShutdownError> {
        let result;
        let mut cancelled_tasks = VecDeque::new();
        {
            let mut queue = self.queue.lock().unwrap();
            result = queue.set_lifecycle(LifecycleState::Stopping);
            if result.is_ok() {
                // Move queued tasks out under the lock so dropping them cannot
                // poison `self.queue` if a captured value panics on `Drop`.
                cancelled_tasks = queue.take_all();
            }
        }
        // Broadcast to both condition variables so idle workers exit and blocked
        // producers wake immediately with `ShuttingDown`.
        if result.is_ok() {
            self.not_empty.notify_all();
            self.not_full.notify_all();
        }

        while let Some(task) = cancelled_tasks.pop_front() {
            task.safe_drop();
        }

        result
    }

    /// Transitions the queue to `Draining` and broadcasts to all waiting workers
    /// and producers.
    ///
    /// Blocked producers wake immediately with `ShuttingDown`, while workers keep
    /// draining queued tasks until the buffer is empty.
    ///
    /// # Errors
    /// - [`ShutdownError::AlreadyDraining`]: Shutdown was already initiated in
    ///   drain mode.
    /// - [`ShutdownError::AlreadyClosed`]: Shutdown was already initiated in
    ///   immediate-stop mode.
    pub(crate) fn set_shutdown_drain(&self) -> Result<(), ShutdownError> {
        let result;
        {
            let mut queue = self.queue.lock().unwrap();
            result = queue.set_lifecycle(LifecycleState::Draining);
        }
        // Broadcast to both condition variables so blocked producers wake with
        // `ShuttingDown` and idle workers wake to observe the empty drained state.
        if result.is_ok() {
            self.not_empty.notify_all();
            self.not_full.notify_all();
        }
        result
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::error::TaskError;

    struct PanickingDrop;

    impl Drop for PanickingDrop {
        fn drop(&mut self) {
            panic!("intentional panic during Drop");
        }
    }

    // Verifies that pushing and withdrawing tasks on `BoundedQueue` preserves
    // strict FIFO ordering and keeps `len()` and `capacity()` accurate.
    #[test]
    fn queue_preserves_fifo_order_and_tracks_len() {
        let capacity = 4;
        let queue = BoundedQueue::new(capacity);
        let execution_order = Arc::new(Mutex::new(Vec::with_capacity(capacity)));

        assert_eq!(queue.capacity(), capacity);
        assert_eq!(queue.len(), 0);

        let mut handles = Vec::with_capacity(capacity);
        for i in 0..capacity {
            let order = Arc::clone(&execution_order);
            let (task, handle) = Task::new(move || {
                order.lock().unwrap().push(i);
                i
            });
            assert_eq!(queue.try_submit_task(task), Ok(()));
            assert_eq!(queue.len(), i + 1);
            handles.push(handle);
        }

        for (expected, handle) in handles.into_iter().enumerate() {
            let task = queue.withdraw_task().unwrap();
            assert_eq!(queue.len(), capacity - expected - 1);
            task.run();
            assert_eq!(handle.join(), Ok(expected));
        }

        let expected_order: Vec<usize> = (0..capacity).collect();
        assert_eq!(*execution_order.lock().unwrap(), expected_order);
        assert_eq!(queue.len(), 0);
        assert_eq!(queue.capacity(), capacity);
    }

    // Verifies that `try_submit_task` returns `Err(TrySubmitError::QueueFull)`
    // when at capacity and calls `safe_drop` on the rejected task so its
    // `TaskHandle` resolves with `Err(TaskError::Cancelled)`.
    #[test]
    fn try_submit_task_rejects_when_full_and_cancels_rejected_task() {
        let capacity = 2;
        let queue = BoundedQueue::new(capacity);

        let (t1, h1) = Task::new(|| 1_usize);
        let (t2, h2) = Task::new(|| 2_usize);
        let (t3, h3) = Task::new(|| 3_usize);

        assert_eq!(queue.try_submit_task(t1), Ok(()));
        assert_eq!(queue.try_submit_task(t2), Ok(()));
        assert_eq!(queue.try_submit_task(t3), Err(TrySubmitError::QueueFull));
        assert_eq!(queue.len(), capacity);
        assert_eq!(h3.join(), Err(TaskError::Cancelled));

        queue.withdraw_task().unwrap().run();
        queue.withdraw_task().unwrap().run();
        assert_eq!(h1.join(), Ok(1));
        assert_eq!(h2.join(), Ok(2));
        assert_eq!(queue.len(), 0);
    }

    // Verifies that after `set_shutdown_drain`, `withdraw_task` continues
    // yielding already-queued tasks in FIFO order and returns `None` once empty.
    #[test]
    fn withdraw_task_drains_remaining_tasks_then_returns_none() {
        let task_count = 3;
        let queue = BoundedQueue::new(task_count);
        let execution_order = Arc::new(Mutex::new(Vec::with_capacity(task_count)));

        let mut handles = Vec::with_capacity(task_count);
        for i in 0..task_count {
            let order = Arc::clone(&execution_order);
            let (task, handle) = Task::new(move || {
                order.lock().unwrap().push(i);
                i
            });
            assert_eq!(queue.try_submit_task(task), Ok(()));
            handles.push(handle);
        }

        assert_eq!(queue.set_shutdown_drain(), Ok(()));

        for (expected, handle) in handles.into_iter().enumerate() {
            let task = queue.withdraw_task().unwrap();
            task.run();
            assert_eq!(handle.join(), Ok(expected));
        }

        assert_eq!(queue.len(), 0);
        assert!(queue.withdraw_task().is_none());
        assert!(queue.withdraw_task().is_none());
        assert_eq!(*execution_order.lock().unwrap(), vec![0, 1, 2]);
    }

    // Verifies that `set_shutdown_now` empties the buffer, causes `withdraw_task`
    // to immediately return `None`, and cancels every previously queued task's
    // `TaskHandle` with `Err(TaskError::Cancelled)`.
    #[test]
    fn set_shutdown_now_clears_queue_and_cancels_unstarted_tasks() {
        let task_count = 3;
        let queue = BoundedQueue::new(4);

        let mut handles = Vec::with_capacity(task_count);
        for i in 0..task_count {
            let (task, handle) = Task::new(move || i);
            assert_eq!(queue.try_submit_task(task), Ok(()));
            handles.push(handle);
        }
        assert_eq!(queue.len(), task_count);

        assert_eq!(queue.set_shutdown_now(), Ok(()));
        assert_eq!(queue.len(), 0);
        assert!(queue.withdraw_task().is_none());

        for handle in handles {
            assert_eq!(handle.join(), Err(TaskError::Cancelled));
        }
    }

    // Verifies that calling `set_shutdown_drain` or `set_shutdown_now` after
    // leaving `Running` returns `Err(ShutdownError::AlreadyDraining)` or
    // `Err(ShutdownError::AlreadyClosed)` respectively.
    #[test]
    fn repeated_shutdown_transitions_return_expected_errors() {
        let drain_queue = BoundedQueue::new(2);
        assert_eq!(drain_queue.set_shutdown_drain(), Ok(()));
        assert_eq!(
            drain_queue.set_shutdown_drain(),
            Err(ShutdownError::AlreadyDraining)
        );
        assert_eq!(
            drain_queue.set_shutdown_now(),
            Err(ShutdownError::AlreadyDraining)
        );

        let stop_queue = BoundedQueue::new(2);
        assert_eq!(stop_queue.set_shutdown_now(), Ok(()));
        assert_eq!(
            stop_queue.set_shutdown_now(),
            Err(ShutdownError::AlreadyClosed)
        );
        assert_eq!(
            stop_queue.set_shutdown_drain(),
            Err(ShutdownError::AlreadyClosed)
        );
    }

    // Verifies that dropping tasks whose captured values panic in `Drop` during
    // `try_submit_task` rejection or `set_shutdown_now` cancellation does not
    // poison `BoundedQueue`'s internal mutex.
    #[test]
    fn safe_drop_on_rejected_and_cancelled_tasks_does_not_poison_mutex() {
        let queue = BoundedQueue::new(1);

        let queued_guard = PanickingDrop;
        let (queued_task, queued_handle) = Task::new(move || drop(queued_guard));
        assert_eq!(queue.try_submit_task(queued_task), Ok(()));

        // Rejection while full drops the task outside the lock via `safe_drop`.
        let rejected_full_guard = PanickingDrop;
        let (rejected_full_task, rejected_full_handle) =
            Task::new(move || drop(rejected_full_guard));
        assert_eq!(
            queue.try_submit_task(rejected_full_task),
            Err(TrySubmitError::QueueFull)
        );
        assert_eq!(rejected_full_handle.join(), Err(TaskError::Cancelled));
        assert_eq!(queue.len(), 1);

        // Immediate shutdown cancels and drops the queued task outside the lock.
        assert_eq!(queue.set_shutdown_now(), Ok(()));
        assert_eq!(queued_handle.join(), Err(TaskError::Cancelled));
        assert_eq!(queue.len(), 0);
        assert!(queue.withdraw_task().is_none());

        // Rejection after shutdown also drops outside the lock without poisoning.
        let rejected_shutdown_guard = PanickingDrop;
        let (rejected_shutdown_task, rejected_shutdown_handle) =
            Task::new(move || drop(rejected_shutdown_guard));
        assert_eq!(
            queue.try_submit_task(rejected_shutdown_task),
            Err(TrySubmitError::ShuttingDown)
        );
        assert_eq!(rejected_shutdown_handle.join(), Err(TaskError::Cancelled));
        assert_eq!(queue.len(), 0);
    }
}
