use std::sync::Arc;
use std::time::Duration;

use crate::error::{SubmitError, SubmitTimeoutError, TrySubmitError};
use crate::queue::BoundedQueue;
use crate::task::{Task, TaskHandle};

#[derive(Clone)]
pub struct Producer {
    bounded_queue: Arc<BoundedQueue>,
}

impl Producer {
    pub(crate) fn new(bounded_queue: Arc<BoundedQueue>) -> Self {
        Self { bounded_queue }
    }

    pub fn submit<F, R>(&self, f: F) -> Result<TaskHandle<R>, SubmitError>
    where
        F: FnOnce() -> R + Send + 'static,
        R: Send + 'static,
    {
        let (task, handle) = Task::new(f);
        self.bounded_queue.submit_task(task)?;
        Ok(handle)
    }

    pub fn try_submit<F, R>(&self, f: F) -> Result<TaskHandle<R>, TrySubmitError>
    where
        F: FnOnce() -> R + Send + 'static,
        R: Send + 'static,
    {
        let (task, handle) = Task::new(f);
        self.bounded_queue.try_submit_task(task)?;
        Ok(handle)
    }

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

    pub fn queue_len(&self) -> usize {
        self.bounded_queue.len()
    }

    pub fn queue_capacity(&self) -> usize {
        self.bounded_queue.capacity()
    }
}
