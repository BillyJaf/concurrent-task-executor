use std::collections::VecDeque;
use std::mem::take;
use std::sync::{Condvar, Mutex};
use std::time::{Duration, Instant};

use crate::error::{ShutdownError, SubmitError, SubmitTimeoutError, TrySubmitError};
use crate::task::Task;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LifecycleState {
    Running,
    Draining,
    Stopping,
}

enum QueuePushError {
    Full(Task),
    ShuttingDown(Task),
}

enum QueuePopError {
    Empty,
    Drained,
    Stopping,
}

struct Queue {
    lifecycle: LifecycleState,
    tasks: VecDeque<Task>,
}

impl Queue {
    fn new(capacity: usize) -> Self {
        Self {
            lifecycle: LifecycleState::Running,
            tasks: VecDeque::with_capacity(capacity),
        }
    }

    fn len(&self) -> usize {
        self.tasks.len()
    }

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

    fn take_all(&mut self) -> VecDeque<Task> {
        take(&mut self.tasks)
    }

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

pub(crate) struct BoundedQueue {
    queue: Mutex<Queue>,
    not_empty: Condvar,
    not_full: Condvar,
    capacity: usize,
}

impl BoundedQueue {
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

    pub(crate) fn len(&self) -> usize {
        let queue = self.queue.lock().unwrap();
        queue.len()
    }

    pub(crate) fn capacity(&self) -> usize {
        self.capacity
    }

    pub(crate) fn submit_task(&self, mut task: Task) -> Result<(), SubmitError> {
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
                    return Err(SubmitError::ShuttingDown);
                }
                Err(QueuePushError::Full(returned)) => {
                    task = returned;
                    queue = self.not_full.wait(queue).unwrap();
                }
            }
        }
    }

    pub(crate) fn try_submit_task(&self, task: Task) -> Result<(), TrySubmitError> {
        let result;
        {
            let mut queue = self.queue.lock().unwrap();
            result = queue.try_push(task, self.capacity);
        }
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
                            queue = self.not_full.wait(queue).unwrap();
                        }
                    }
                }
            }
        }
    }

    pub(crate) fn withdraw_task(&self) -> Option<Task> {
        let mut queue = self.queue.lock().unwrap();
        loop {
            match queue.try_pop() {
                Ok(task) => {
                    drop(queue);
                    self.not_full.notify_one();
                    return Some(task);
                }
                Err(QueuePopError::Stopping) => {
                    return None;
                }
                Err(QueuePopError::Drained) => {
                    return None;
                }
                Err(QueuePopError::Empty) => {
                    queue = self.not_empty.wait(queue).unwrap();
                }
            }
        }
    }

    pub(crate) fn set_shutdown_now(&self) -> Result<(), ShutdownError> {
        let result;
        let mut cancelled_tasks = VecDeque::new();
        {
            let mut queue = self.queue.lock().unwrap();
            result = queue.set_lifecycle(LifecycleState::Stopping);
            if result.is_ok() {
                cancelled_tasks = queue.take_all();
            }
        }
        self.not_empty.notify_all();
        self.not_full.notify_all();

        while let Some(task) = cancelled_tasks.pop_front() {
            task.safe_drop();
        }

        result
    }

    pub(crate) fn set_shutdown_drain(&self) -> Result<(), ShutdownError> {
        let result;
        {
            let mut queue = self.queue.lock().unwrap();
            result = queue.set_lifecycle(LifecycleState::Draining);
        }
        self.not_empty.notify_all();
        self.not_full.notify_all();
        result
    }
}
