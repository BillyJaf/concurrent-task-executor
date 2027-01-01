use std::sync::Arc;
use std::{thread, thread::JoinHandle};

use crate::error::ConfigError;
use crate::producer::Producer;
use crate::queue::BoundedQueue;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ShutdownPolicy {
    #[default]
    Drain,
    Now,
}

pub struct Executor {
    drop_policy: ShutdownPolicy,
    worker_handles: Vec<JoinHandle<()>>,
    bounded_queue: Arc<BoundedQueue>,
}

impl Executor {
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

    pub fn with_drop_policy(mut self, policy: ShutdownPolicy) -> Self {
        self.drop_policy = policy;
        self
    }

    pub fn set_drop_policy(&mut self, policy: ShutdownPolicy) {
        self.drop_policy = policy;
    }

    pub fn producer(&self) -> Producer {
        Producer::new(self.bounded_queue.clone())
    }

    pub fn worker_count(&self) -> usize {
        self.worker_handles.len()
    }

    pub fn queue_len(&self) -> usize {
        self.bounded_queue.len()
    }

    pub fn queue_capacity(&self) -> usize {
        self.bounded_queue.capacity()
    }

    pub fn shutdown_drain(mut self) {
        self.shutdown_inner(ShutdownPolicy::Drain);
    }

    pub fn shutdown_now(mut self) {
        self.shutdown_inner(ShutdownPolicy::Now);
    }

    fn shutdown_inner(&mut self, policy: ShutdownPolicy) {
        if self.worker_handles.is_empty() {
            return;
        }

        match policy {
            ShutdownPolicy::Drain => {
                let _ = self.bounded_queue.set_shutdown_drain();
            }
            ShutdownPolicy::Now => {
                let _ = self.bounded_queue.set_shutdown_now();
            }
        }

        while let Some(handle) = self.worker_handles.pop() {
            let _ = handle.join();
        }
    }
}

impl Drop for Executor {
    fn drop(&mut self) {
        self.shutdown_inner(self.drop_policy);
    }
}
