pub mod executor;
mod queue;
mod task;

#[cfg(test)]
mod test {
    use super::executor::Executor;
    use super::queue::QueueError;

    #[test]
    pub fn submit_task_no_workers() {
        let num_workers: u8 = 0;
        let queue_size: usize = 1;
        let mut executor= Executor::new(num_workers, queue_size);

        let task = || {
            println!("Hello, World!")
        };

        let result = executor.submit_task(task);
        assert_eq!(Ok(()), result);

        assert_eq!(1, executor.curr_queue_size());

        executor.complete_started_tasks_and_shutdown();
    }

    #[test]
    pub fn submit_multiple_tasks_no_workers() {
        let num_workers: u8 = 0;
        let queue_size: usize = 3;
        let mut executor= Executor::new(num_workers, queue_size);

        let task_one = || {
            println!("1: Hello, World!")
        };

        let task_two = || {
            println!("2: Hello, World!")
        };

        let task_three = || {
            println!("3: Hello, World!")
        };

        let result = executor.submit_task(task_one);
        assert_eq!(Ok(()), result);

        let result = executor.submit_task(task_two);
        assert_eq!(Ok(()), result);

        let result = executor.submit_task(task_three);
        assert_eq!(Ok(()), result);

        assert_eq!(3, executor.curr_queue_size());

        executor.complete_started_tasks_and_shutdown();
    }

    #[test]
    pub fn submit_one_task_with_one_worker() {
        let num_workers: u8 = 1;
        let queue_size: usize = 1;
        let mut executor= Executor::new(num_workers, queue_size);

        let task = || {
            println!("Hello, World!")
        };

        let result = executor.submit_task(task);
        assert_eq!(Ok(()), result);

        assert_eq!(1, executor.curr_queue_size());

        executor.complete_started_tasks_and_shutdown();
    }

    #[test]
    pub fn submit_multiple_tasks_with_one_worker() {
        let num_workers: u8 = 1;
        let queue_size: usize = 3;
        let mut executor= Executor::new(num_workers, queue_size);

        let task = || {
            println!("Hello, World!")
        };

        let result = executor.submit_task(task.clone());
        assert_eq!(Ok(()), result);

        let result = executor.submit_task(task.clone());
        assert_eq!(Ok(()), result);

        let result = executor.submit_task(task.clone());
        assert_eq!(Ok(()), result);

        executor.complete_started_tasks_and_shutdown();
    }

    #[test]
    pub fn submit_multiple_tasks_with_multiple_workers() {
        let num_workers: u8 = 5;
        let queue_size: usize = 5;
        let mut executor= Executor::new(num_workers, queue_size);

        let task = || {
            println!("Hello, World!")
        };

        let result = executor.submit_task(task.clone());
        assert_eq!(Ok(()), result);

        let result = executor.submit_task(task.clone());
        assert_eq!(Ok(()), result);

        let result = executor.submit_task(task.clone());
        assert_eq!(Ok(()), result);

        let result = executor.submit_task(task.clone());
        assert_eq!(Ok(()), result);

        let result = executor.submit_task(task.clone());
        assert_eq!(Ok(()), result);

        executor.complete_started_tasks_and_shutdown();
    }

    #[test]
    pub fn submit_multiple_tasks_with_multiple_workers_and_backlog() {
        let num_workers: u8 = 2;
        let queue_size: usize = 5;
        let mut executor= Executor::new(num_workers, queue_size);

        let task = || {
            println!("Hello, World!")
        };

        for _ in 0..5 {
            let result = executor.submit_task(task.clone());
            assert_eq!(Ok(()), result);
        }

        executor.complete_all_tasks_and_shutdown();
    }

    #[test]
    pub fn submit_too_many_tasks() {
        let num_workers: u8 = 0;
        let queue_size: usize = 1;
        let mut executor= Executor::new(num_workers, queue_size);

        let task = || {
            println!("Hello, World!")
        };

        let result = executor.submit_task(task.clone());
        assert_eq!(Ok(()), result);

        let result = executor.submit_task(task.clone());
        assert_eq!(Err(QueueError::QueueFull), result);

        executor.complete_started_tasks_and_shutdown();
    }

    #[test]
    pub fn submit_different_return_type_tasks() {
        let num_workers: u8 = 1;
        let queue_size: usize = 2;
        let mut executor= Executor::new(num_workers, queue_size);

        let task_one = || {
            1
        };

        let task_two = || {
            "Hello, World!"
        };

        let result = executor.submit_task(task_one);
        assert_eq!(Ok(()), result);

        let result = executor.submit_task(task_two);
        assert_eq!(Ok(()), result);

        executor.complete_started_tasks_and_shutdown();
    }
}
