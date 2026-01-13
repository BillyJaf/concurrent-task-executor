use std::collections::VecDeque;

use crate::task::Task;

pub struct Queue {
    max_queue_size: usize,
    shutdown: bool,
    empty_then_shutdown: bool,
    queue: VecDeque<Task>,
}

#[derive(Debug, Eq, PartialEq)]
pub enum QueueError {
    QueueEmpty,
    QueueFull,
}

impl Queue {
    pub fn new(max_queue_size: usize) -> Self {
        Queue { 
            max_queue_size, 
            shutdown: false,
            empty_then_shutdown: false,
            queue: VecDeque::with_capacity(max_queue_size) 
        }
    }

    pub fn shutdown(&self) -> bool {
        self.shutdown
    }

    pub fn empty_then_shutdown(&self) -> bool {
        self.empty_then_shutdown
    }

    pub fn curr_queue_size(&self) -> usize {
        self.queue.len()
    }

    pub fn set_shutdown(&mut self) {
        self.shutdown = true;
    }

    pub fn set_empty_then_shutdown(&mut self) {
        self.empty_then_shutdown = true;
    }

    pub fn try_submit(&mut self, task: Task) -> Result<(), QueueError> {
        if self.queue.len() >= self.max_queue_size {
            Err(QueueError::QueueFull)
        } else {
            self.queue.push_back(task);
            Ok(())
        }
    }

    pub fn try_retrieve(&mut self) -> Result<Task, QueueError> {
        if self.queue.is_empty() {
            Err(QueueError::QueueEmpty)
        } else {
            Ok(self.queue.pop_front().unwrap())
        }
    }
}

