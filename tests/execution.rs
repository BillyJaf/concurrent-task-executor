//! Integration tests for executor configuration, inspection, task execution,
//! FIFO ordering, parallelism, multi-producer submission, and handle lifecycle.

use std::sync::{
    Arc, Barrier, Mutex,
    atomic::{AtomicUsize, Ordering},
    mpsc,
};
use std::thread;

use concurrent_task_executor::{ConfigError, Executor};

// Verifies that `Executor::new(0, max_queue_size)` returns
// `Err(ConfigError::ZeroWorkers)`.
#[test]
fn new_rejects_zero_workers() {
    let num_workers = 0;
    let max_queue_size = 4;

    assert_eq!(
        Executor::new(num_workers, max_queue_size).unwrap_err(),
        ConfigError::ZeroWorkers
    );
}

// Verifies that `Executor::new(num_workers, 0)` returns
// `Err(ConfigError::ZeroQueueCapacity)`.
#[test]
fn new_rejects_zero_queue_capacity() {
    let num_workers = 2;
    let max_queue_size = 0;

    assert_eq!(
        Executor::new(num_workers, max_queue_size).unwrap_err(),
        ConfigError::ZeroQueueCapacity
    );
}

// Verifies that the minimum valid configuration (`1` worker, queue capacity `1`)
// constructs cleanly, executes a submitted task, and yields its return value.
#[test]
fn min_valid_configuration_executes_task() {
    let num_workers = 1;
    let capacity = 1;
    let executor = Executor::new(num_workers, capacity).unwrap();
    let producer = executor.producer();

    let handle = producer.submit(|| 42).unwrap();
    assert_eq!(handle.join(), Ok(42));

    executor.shutdown_drain();
}

// Verifies that `Executor::worker_count`, `Executor::queue_capacity`,
// `Producer::queue_capacity`, and both `queue_len` methods report accurate
// counts while a worker is gated and tasks sit in the queue.
#[test]
fn inspection_methods_report_pool_and_queue_metrics() {
    let num_workers = 1;
    let capacity = 4;
    let executor = Executor::new(num_workers, capacity).unwrap();
    let producer = executor.producer();
    let (started_tx, started_rx) = mpsc::channel::<()>();
    let (release_tx, release_rx) = mpsc::channel::<()>();

    assert_eq!(executor.worker_count(), num_workers);
    assert_eq!(executor.queue_capacity(), capacity);
    assert_eq!(producer.queue_capacity(), capacity);
    assert_eq!(executor.queue_len(), 0);
    assert_eq!(producer.queue_len(), 0);

    // Pin the sole worker so subsequent tasks remain buffered in the queue.
    let blocker = producer
        .submit(move || {
            started_tx.send(()).unwrap();
            release_rx.recv().unwrap();
        })
        .unwrap();
    started_rx.recv().unwrap();

    let h1 = producer.submit(|| 1).unwrap();
    let h2 = producer.submit(|| 2).unwrap();
    let h3 = producer.submit(|| 3).unwrap();

    assert_eq!(executor.queue_len(), 3);
    assert_eq!(producer.queue_len(), 3);

    release_tx.send(()).unwrap();
    assert_eq!(blocker.join(), Ok(()));
    assert_eq!(h1.join(), Ok(1));
    assert_eq!(h2.join(), Ok(2));
    assert_eq!(h3.join(), Ok(3));

    assert_eq!(executor.queue_len(), 0);
    assert_eq!(producer.queue_len(), 0);

    executor.shutdown_drain();
}

// Verifies that with a single worker gated on a channel/barrier and multiple
// tasks buffered in the queue, releasing the gate executes every queued task
// in strict FIFO order.
#[test]
fn single_worker_executes_queued_tasks_in_fifo_order() {
    let num_workers = 1;
    let task_count = 8;
    let capacity = task_count + 1;
    let executor = Executor::new(num_workers, capacity).unwrap();
    let producer = executor.producer();
    let (started_tx, started_rx) = mpsc::channel::<()>();
    let (release_tx, release_rx) = mpsc::channel::<()>();
    let execution_order: Arc<Mutex<Vec<usize>>> =
        Arc::new(Mutex::new(Vec::with_capacity(task_count)));

    // Pin the single worker so all tasks accumulate in the queue before running.
    let blocker = producer
        .submit(move || {
            started_tx.send(()).unwrap();
            release_rx.recv().unwrap();
        })
        .unwrap();
    started_rx.recv().unwrap();

    let mut handles = Vec::with_capacity(task_count);
    for i in 0..task_count {
        let order = Arc::clone(&execution_order);
        handles.push(
            producer
                .submit(move || {
                    order.lock().unwrap().push(i);
                    i
                })
                .unwrap(),
        );
    }

    release_tx.send(()).unwrap();
    assert_eq!(blocker.join(), Ok(()));

    for (expected, handle) in handles.into_iter().enumerate() {
        assert_eq!(handle.join(), Ok(expected));
    }

    let expected_order: Vec<usize> = (0..task_count).collect();
    assert_eq!(*execution_order.lock().unwrap(), expected_order);

    executor.shutdown_drain();
}

// Verifies that closures returning distinct owned types (e.g., integers,
// `String`, custom structs) share the same queue and deliver their typed
// values through each `TaskHandle<R>::join`.
#[test]
fn tasks_return_heterogeneous_typed_values() {
    #[derive(Debug, PartialEq, Eq)]
    struct CustomResult {
        id: usize,
        label: String,
    }

    let num_workers = 2;
    let capacity = 8;
    let executor = Executor::new(num_workers, capacity).unwrap();
    let producer = executor.producer();

    let int_handle = producer.submit(|| 123_i64).unwrap();
    let string_handle = producer.submit(|| String::from("hello")).unwrap();
    let vec_handle = producer.submit(|| vec![1_u8, 2, 3]).unwrap();
    let struct_handle = producer
        .submit(|| CustomResult {
            id: 7,
            label: String::from("typed"),
        })
        .unwrap();

    assert_eq!(int_handle.join(), Ok(123_i64));
    assert_eq!(string_handle.join(), Ok(String::from("hello")));
    assert_eq!(vec_handle.join(), Ok(vec![1_u8, 2, 3]));
    assert_eq!(
        struct_handle.join(),
        Ok(CustomResult {
            id: 7,
            label: String::from("typed"),
        })
    );

    executor.shutdown_drain();
}

// Verifies true parallel execution outside the queue lock by submitting `N`
// tasks to an `N`-worker executor that all synchronise on an `N`-party
// `std::sync::Barrier`.
#[test]
fn workers_execute_tasks_in_parallel_outside_queue_lock() {
    let num_workers = 4;
    let capacity = num_workers;
    let executor = Executor::new(num_workers, capacity).unwrap();
    let producer = executor.producer();
    let barrier = Arc::new(Barrier::new(num_workers));

    // Only succeeds if all `num_workers` threads reach the barrier concurrently.
    let handles: Vec<_> = (0..num_workers)
        .map(|i| {
            let barrier = Arc::clone(&barrier);
            producer
                .submit(move || {
                    barrier.wait();
                    i
                })
                .unwrap()
        })
        .collect();

    for (expected, handle) in handles.into_iter().enumerate() {
        assert_eq!(handle.join(), Ok(expected));
    }

    executor.shutdown_drain();
}

// Verifies multi-producer concurrency by cloning `Producer` across multiple
// caller threads submitting concurrently, asserting every task runs exactly
// once and returns its expected typed value.
#[test]
fn multiple_cloned_producers_submit_concurrently() {
    let num_workers = 4;
    let capacity = 16;
    let num_producers = 4;
    let tasks_per_producer = 50;
    let executor = Executor::new(num_workers, capacity).unwrap();
    let producer = executor.producer();
    let completed = Arc::new(AtomicUsize::new(0));

    // Phase 1: Spawn producer threads; each submits its batch and returns the handles.
    let mut threads = Vec::with_capacity(num_producers);
    for producer_id in 0..num_producers {
        let producer = producer.clone();
        let completed = Arc::clone(&completed);

        threads.push(thread::spawn(move || {
            let mut handles = Vec::with_capacity(tasks_per_producer);
            for task_id in 0..tasks_per_producer {
                let completed = Arc::clone(&completed);
                let handle = producer
                    .submit(move || {
                        completed.fetch_add(1, Ordering::Relaxed);
                        (producer_id, task_id)
                    })
                    .unwrap();
                handles.push(handle);
            }
            handles
        }));
    }

    // Phase 2: Collect each producer's handles and verify every task result.
    for (producer_id, thread) in threads.into_iter().enumerate() {
        let handles = thread.join().unwrap();
        for (task_id, handle) in handles.into_iter().enumerate() {
            assert_eq!(handle.join(), Ok((producer_id, task_id)));
        }
    }

    assert_eq!(
        completed.load(Ordering::Acquire),
        num_producers * tasks_per_producer
    );

    executor.shutdown_drain();
}

// Verifies fire-and-forget semantics: dropping a `TaskHandle<R>` before its
// task runs still allows the worker to execute the task cleanly without
// blocking or panicking (verified via a channel or atomic signal).
#[test]
fn dropped_task_handle_runs_fire_and_forget() {
    let num_workers = 2;
    let capacity = 4;
    let executor = Executor::new(num_workers, capacity).unwrap();
    let producer = executor.producer();
    let (allow_run_tx, allow_run_rx) = mpsc::channel::<()>();
    let (done_tx, done_rx) = mpsc::channel::<()>();

    let handle = producer
        .submit(move || {
            allow_run_rx.recv().unwrap();
            done_tx.send(()).unwrap();
            99
        })
        .unwrap();

    // Drop the handle before the task finishes and attempts to send its result.
    drop(handle);
    allow_run_tx.send(()).unwrap();

    // Confirm the detached task still executed cleanly and workers stay healthy.
    done_rx.recv().unwrap();
    assert_eq!(producer.submit(|| 123).unwrap().join(), Ok(123));

    executor.shutdown_drain();
}
