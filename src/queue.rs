use std::collections::{VecDeque};
use std::sync::{Condvar, Mutex};
use std::time::Duration;

use crate::error::{QueueError, ShutdownError, SubmitError, SubmitTimeoutError, TrySubmitError};
use crate::task::Task;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LifecycleState {
    Running,
    Draining,
    Stopping,
}

struct Queue {
    lifecycle: LifecycleState,
    deq: VecDeque<Task>,
}

impl Queue {
    fn new(capacity: usize) -> Self {
        Self {
            lifecycle: LifecycleState::Running,
            deq: VecDeque::with_capacity(capacity),
        }
    }

    fn len(&self) -> usize {
        self.deq.len()
    }

    fn push(&mut self, task: Task, capacity: usize) -> Result<(), QueueError> {
        if self.lifecycle != LifecycleState::Running {
            Err(QueueError::ShuttingDown)
        } else if self.deq.len() == capacity {
            Err(QueueError::QueueFull)
        } else {
            Ok(self.deq.push_back(task))
        }
    }

    fn pop(&mut self) -> Option<Task> {
        self.deq.pop_front()
    }

    fn clear(&mut self) {
        self.deq.clear()
    }

    fn set_lifecycle(&mut self, lifecycle_state: LifecycleState) -> Result<(), ShutdownError> {
        match self.lifecycle {
            LifecycleState::Running => {
                self.lifecycle = lifecycle_state;
                Ok(())
            }
            LifecycleState::Draining => Err(ShutdownError::AlreadyDraining),
            LifecycleState::Stopping => Err(ShutdownError::AlreadyClosed),
        }
    }
}

pub(crate) struct BoundedQueue {
    guarded_queue: Mutex<Queue>,
    non_empty_queue: Condvar,
    non_full_queue: Condvar,
    capacity: usize,
}

impl BoundedQueue {
    pub fn new(capacity: usize) -> Self {
        todo!();
    }

    pub fn len(&self) -> usize {
        let queue = self.guarded_queue.lock().unwrap();
        queue.len()
    }

    pub fn capacity(&self) -> usize {
        self.capacity
    }

    pub fn submit_task(&self, task: Task) -> Result<(), SubmitError> {
        todo!();
    }

    pub fn try_submit_task(&self, task: Task) -> Result<(), TrySubmitError> {
        todo!();
    }

    pub fn try_submit_task_with_timeout(
        &self,
        task: Task,
        timeout_duration: Duration,
    ) -> Result<(), SubmitTimeoutError> {
        todo!();
    }

    pub fn withdraw_task(&self) -> Option<Task> {
        todo!();
    }

    pub fn set_shutdown_now(&self) -> Result<(), ShutdownError> {
        let result;
        {
            let mut queue = self.guarded_queue.lock().unwrap();
            result = queue.set_lifecycle(LifecycleState::Stopping);
            if result.is_ok() {
                queue.clear();
            }
        }
        self.non_empty_queue.notify_all();
        self.non_full_queue.notify_all();
        result
    }

    pub fn set_shutdown_drain(&self) -> Result<(), ShutdownError> {
        let result;
        {
            let mut queue = self.guarded_queue.lock().unwrap();
            result = queue.set_lifecycle(LifecycleState::Draining);
        }
        self.non_empty_queue.notify_all();
        self.non_full_queue.notify_all();
        result
    }
}
