use std::{sync::{Arc, Condvar, Mutex, atomic::{AtomicBool, Ordering}}, thread::{self, JoinHandle}};

use crate::{queue::{Queue, QueueError}, task::Task};

pub struct Executor {
    tasks_submitted: usize,
    guarded_queue: Arc<(Mutex<Queue>, Condvar)>,
}

impl Executor {
    pub fn new(num_workers: u8, max_queue_size: usize) -> Self {
        let queue = Queue::new(max_queue_size);
        let guarded_queue = Arc::new((Mutex::new(queue), Condvar::new()));

        for worker in 1..num_workers+1 {

            println!("[BOOT] Created worker {}", worker);
            let guarded_queue_clone = guarded_queue.clone();
            let handle = thread::spawn(move || {
                    loop {
                        let task = {
                            let (lock, cond) = &*guarded_queue_clone;
                            let mut queue = lock.lock().unwrap();
                            while queue.curr_queue_size() == 0 {
                                queue = cond.wait(queue).unwrap();
                            }
                            queue.try_retrieve().unwrap()
                        };

                        let id = task.id();
                        println!("[INFO] Worker {} beginning task {}", worker, id);
                        task.run();
                        println!("[INFO] Worker {} finished task {}", worker, id);
                    };
                }
            );
        }

        Executor { 
            tasks_submitted: 0,
            guarded_queue,
        }
    }

    pub fn submit_task<F, R>(&mut self, task: F) -> Result<(), QueueError> 
        where F: FnOnce() -> R + Send + 'static
    {
        let task_id = self.tasks_submitted + 1;
        let task = Task::new(task_id, task);

        let (lock, cond) = &*self.guarded_queue;
        let mut queue = lock.lock().unwrap();

        let submission_status = queue.try_submit(task);

        match submission_status {
            Ok(()) => {
                self.tasks_submitted += 1;
                cond.notify_one();
            },
            Err(ref e) => { println!("{}", format!("[ERR] Failed to submit task: {:?}", e)) }
        };

        submission_status
    }

    // pub fn shutdown(&self) -> usize {
    //     self.active.store(false, Ordering::Release);

    //     let (lock, cond) = &*self.guarded_queue;
    //     let queue = lock.lock().unwrap();
    //     queue.curr_queue_size()
    // }

    pub fn curr_queue_size(&self) -> usize {
        let (lock, _) = &*self.guarded_queue;
        let queue = lock.lock().unwrap();
        queue.curr_queue_size()
    }
}