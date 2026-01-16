use std::{sync::{Arc, Condvar, Mutex, MutexGuard}, thread::{self, JoinHandle}};

use crate::{queue::{Queue, QueueError}, task::Task};

pub struct Executor {
    tasks_submitted: usize,
    workers: Vec<JoinHandle<()>>,
    guarded_queue: Arc<(Mutex<Queue>, Condvar)>,
}

impl Executor {
    pub fn new(num_workers: u8, max_queue_size: usize) -> Self {
        let queue: Queue = Queue::new(max_queue_size);
        let mut workers: Vec<JoinHandle<()>> = Vec::with_capacity(max_queue_size);
        let guarded_queue: Arc<(Mutex<Queue>, Condvar)> = Arc::new((Mutex::new(queue), Condvar::new()));

        for worker_id in 1..num_workers+1 {

            println!("[SYS] Created worker {}", worker_id);
            let guarded_queue_clone: Arc<(Mutex<Queue>, Condvar)> = guarded_queue.clone();
            let worker_handle: JoinHandle<()> = thread::spawn(move || {
                    'find_task: loop {
                        let task = {
                            let (lock, cond): &(Mutex<Queue>, Condvar) = &*guarded_queue_clone;
                            let mut queue: MutexGuard<'_, Queue> = lock.lock().unwrap();

                            if queue.shutdown() {
                                break;
                            }

                            while queue.curr_queue_size() == 0 {

                                if queue.empty_then_shutdown() {
                                    break 'find_task;
                                }

                                queue = cond.wait(queue).unwrap();

                                if queue.shutdown() {
                                    break 'find_task;
                                }
                            }

                            let task: Task = queue.try_retrieve().unwrap();
                            println!("[SYS] Worker {} beginning task {}", worker_id, task.id());
                            task
                        };

                        let task_id: usize = task.id();
                        task.run();
                        println!("[SYS] Worker {} finished task {}", worker_id, task_id);
                    };
                    println!("[SYS] Worker {} has shutdown", worker_id);
                }
            );
            workers.push(worker_handle);
        }

        Executor { 
            tasks_submitted: 0,
            workers,
            guarded_queue,
        }
    }

    pub fn submit_task<F, R>(&mut self, task: F) -> Result<(), QueueError> 
        where F: FnOnce() -> R + Send + 'static
    {
        let task_id: usize = self.tasks_submitted + 1;
        let task: Task = Task::new(task_id, task);

        let (lock, cond): &(Mutex<Queue>, Condvar) = &*self.guarded_queue;
        let mut queue: MutexGuard<'_, Queue> = lock.lock().unwrap();

        let submission_status: Result<(), QueueError> = queue.try_submit(task);

        match submission_status {
            Ok(()) => {
                self.tasks_submitted += 1;
                cond.notify_one();
            },
            Err(ref e) => { println!("{}", format!("[ERR] Failed to submit task: {:?}", e)) }
        };

        submission_status
    }

    pub fn complete_started_tasks_and_shutdown(self) {

        println!("[USER] Shutdown requested, allowing assigned tasks to complete");

        {
            let (lock, cond) = &*self.guarded_queue;
            let mut queue = lock.lock().unwrap();
            println!("[SYS] Shutdown started");
            queue.set_shutdown();
            cond.notify_all();
        }

        for worker in self.workers {
            worker.join().unwrap();
        }

        println!("[SYS] Shutdown complete");
    }

    pub fn complete_all_tasks_and_shutdown(self) {

        println!("[USER] Shutdown requested, allowing all queued tasks to complete");

        {
            let (lock, cond) = &*self.guarded_queue;
            let mut queue = lock.lock().unwrap();
            println!("[SYS] Shutdown started");
            queue.set_empty_then_shutdown();
            cond.notify_all();
        }

        for worker in self.workers {
            worker.join().unwrap();
        }

        println!("[SYS] Shutdown complete");
    }

    pub fn curr_queue_size(&self) -> usize {
        let (lock, _) = &*self.guarded_queue;
        let queue = lock.lock().unwrap();
        queue.curr_queue_size()
    }
}