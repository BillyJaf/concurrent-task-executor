//! Integration tests for panic isolation, panicking-`Drop` safety on rejected
//! or cancelled tasks, and high-contention stress verification.

use std::panic;
use std::sync::{
    Arc, Barrier,
    atomic::{AtomicUsize, Ordering},
    mpsc,
};
use std::thread;
use std::time::Duration;

use concurrent_task_executor::{
    Executor, SubmitError, SubmitTimeoutError, TaskError, TrySubmitError,
};

struct PanickingDrop;

impl Drop for PanickingDrop {
    fn drop(&mut self) {
        panic!("intentional panic during Drop");
    }
}

struct CountedPanickingDrop(Arc<AtomicUsize>);

impl Drop for CountedPanickingDrop {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::AcqRel);
        panic!("intentional panic during Drop");
    }
}

// Verifies panic isolation and zero pool shrinkage: submits more panicking
// tasks than `worker_count` (each resolving to `Err(TaskError::Panicked)`),
// then runs `N` barrier-synchronised healthy tasks on the `N`-worker pool to
// prove every worker survived.
#[test]
fn panicking_tasks_do_not_shrink_worker_pool() {
    let num_workers = 4;
    let panic_task_count = num_workers * 3;
    let capacity = panic_task_count;
    let executor = Executor::new(num_workers, capacity).unwrap();
    let producer = executor.producer();
    let barrier = Arc::new(Barrier::new(num_workers));

    // Submit more panicking tasks than workers and verify each panic is isolated.
    let mut panic_handles = Vec::with_capacity(panic_task_count);
    for _ in 0..panic_task_count {
        panic_handles.push(
            producer
                .submit(|| -> usize {
                    panic!("intentional task panic");
                })
                .unwrap(),
        );
    }

    for handle in panic_handles {
        assert_eq!(handle.join(), Err(TaskError::Panicked));
    }

    // Prove all `num_workers` threads are still alive using an `N`-party barrier.
    let mut healthy_handles = Vec::with_capacity(num_workers);
    for i in 0..num_workers {
        let barrier = Arc::clone(&barrier);
        healthy_handles.push(
            producer
                .submit(move || {
                    barrier.wait();
                    i
                })
                .unwrap(),
        );
    }

    for (expected, handle) in healthy_handles.into_iter().enumerate() {
        assert_eq!(handle.join(), Ok(expected));
    }

    executor.shutdown_drain();
}

// Verifies that returning a value whose `Drop` panics from a detached
// (fire-and-forget) task does not terminate worker threads or shrink pool
// capacity.
#[test]
fn panicking_drop_of_detached_return_value_does_not_shrink_worker_pool() {
    let num_workers = 4;
    let capacity = num_workers;
    let executor = Executor::new(num_workers, capacity).unwrap();
    let producer = executor.producer();
    let gate = Arc::new(Barrier::new(num_workers + 1));
    let drops = Arc::new(AtomicUsize::new(0));

    // Hold all `num_workers` tasks at the gate, drop every `TaskHandle` first
    // so the channels are guaranteed closed, then release the workers so each
    // drops `SendError(Ok(CountedPanickingDrop))` on its worker thread.
    let mut detached_handles = Vec::with_capacity(num_workers);
    for _ in 0..num_workers {
        let gate = Arc::clone(&gate);
        let drops = Arc::clone(&drops);
        detached_handles.push(
            producer
                .submit(move || {
                    gate.wait();
                    CountedPanickingDrop(drops)
                })
                .unwrap(),
        );
    }

    drop(detached_handles);
    gate.wait();

    // Prove every worker survived and completed the panicking drop before
    // taking new work by synchronising all `num_workers` threads on a barrier.
    let barrier = Arc::new(Barrier::new(num_workers));
    let mut healthy_handles = Vec::with_capacity(num_workers);
    for i in 0..num_workers {
        let barrier = Arc::clone(&barrier);
        healthy_handles.push(
            producer
                .submit(move || {
                    barrier.wait();
                    i
                })
                .unwrap(),
        );
    }

    for (expected, handle) in healthy_handles.into_iter().enumerate() {
        assert_eq!(handle.join(), Ok(expected));
    }
    assert_eq!(drops.load(Ordering::Acquire), num_workers);

    executor.shutdown_drain();
}

// Verifies that tasks panicking via `panic_any` with a payload whose `Drop`
// panics still report `Err(TaskError::Panicked)` (never `TaskError::Cancelled`),
// complete payload teardown before `join()` returns, and leave all workers
// alive.
#[test]
fn panicking_drop_of_panic_payload_reports_panicked_and_keeps_workers_alive() {
    let num_workers = 4;
    let panic_task_count = num_workers * 2;
    let executor = Executor::new(num_workers, panic_task_count).unwrap();
    let producer = executor.producer();
    let drops = Arc::new(AtomicUsize::new(0));

    let mut panic_handles = Vec::with_capacity(panic_task_count);
    for _ in 0..panic_task_count {
        let drops = Arc::clone(&drops);
        panic_handles.push(
            producer
                .submit(move || -> usize {
                    panic::panic_any(CountedPanickingDrop(drops));
                })
                .unwrap(),
        );
    }

    for handle in panic_handles {
        assert_eq!(handle.join(), Err(TaskError::Panicked));
    }
    assert_eq!(drops.load(Ordering::Acquire), panic_task_count);

    // Prove all `num_workers` threads are still alive using an `N`-party barrier.
    let barrier = Arc::new(Barrier::new(num_workers));
    let mut healthy_handles = Vec::with_capacity(num_workers);
    for i in 0..num_workers {
        let barrier = Arc::clone(&barrier);
        healthy_handles.push(
            producer
                .submit(move || {
                    barrier.wait();
                    i
                })
                .unwrap(),
        );
    }

    for (expected, handle) in healthy_handles.into_iter().enumerate() {
        assert_eq!(handle.join(), Ok(expected));
    }

    executor.shutdown_drain();
}

// Verifies that cancelling multiple queued tasks whose captured values panic
// in `Drop` during `Executor::shutdown_now` does not poison the queue mutex or
// trigger a double-panic abort, resolves every cancelled handle with
// `Err(TaskError::Cancelled)`, and lets shutdown finish cleanly.
#[test]
fn panicking_drop_on_cancelled_tasks_does_not_poison_queue() {
    let num_workers = 1;
    let cancelled_count = 3;
    let capacity = cancelled_count;
    let executor = Executor::new(num_workers, capacity).unwrap();
    let producer = executor.producer();
    let (started_tx, started_rx) = mpsc::channel::<()>();
    let (release_tx, release_rx) = mpsc::channel::<()>();

    // Pin the sole worker on an in-flight task.
    let inflight = producer
        .try_submit(move || {
            started_tx.send(()).unwrap();
            release_rx.recv().unwrap();
            42
        })
        .unwrap();
    started_rx.recv().unwrap();

    // Queue multiple tasks whose captured values panic when dropped.
    let mut cancelled_handles = Vec::with_capacity(cancelled_count);
    for _ in 0..cancelled_count {
        let guard = PanickingDrop;
        cancelled_handles.push(producer.try_submit(move || drop(guard)).unwrap());
    }

    // Immediate shutdown cancels and drops every queued task outside the lock.
    let shutdown_thread = thread::spawn(move || executor.shutdown_now());

    for handle in cancelled_handles {
        assert_eq!(handle.join(), Err(TaskError::Cancelled));
    }

    release_tx.send(()).unwrap();
    shutdown_thread.join().unwrap();
    assert_eq!(inflight.join(), Ok(42));

    // Accessing the queue afterwards confirms the mutex was never poisoned.
    assert_eq!(producer.queue_len(), 0);
    assert_eq!(
        producer.try_submit(|| ()).unwrap_err(),
        TrySubmitError::ShuttingDown
    );
}

// Verifies that rejecting tasks whose captured values panic in `Drop` via
// `try_submit` (`QueueFull`), `submit_timeout` (`TimedOut`), and post-shutdown
// `submit` (`ShuttingDown`) does not poison the queue mutex or break later
// operations.
#[test]
fn panicking_drop_on_rejected_submission_does_not_poison_queue() {
    let num_workers = 1;
    let capacity = 1;
    let timeout = Duration::from_millis(20);
    let executor = Executor::new(num_workers, capacity).unwrap();
    let producer = executor.producer();
    let (started_tx, started_rx) = mpsc::channel::<()>();
    let (release_tx, release_rx) = mpsc::channel::<()>();

    // Pin the sole worker and fill the queue to capacity.
    let blocker = producer
        .try_submit(move || {
            started_tx.send(()).unwrap();
            release_rx.recv().unwrap();
        })
        .unwrap();
    started_rx.recv().unwrap();

    let queued = producer.try_submit(|| 1).unwrap();

    // Rejection via `try_submit` (`QueueFull`).
    let guard = PanickingDrop;
    assert_eq!(
        producer.try_submit(move || drop(guard)).unwrap_err(),
        TrySubmitError::QueueFull
    );

    // Rejection via `submit_timeout` (`TimedOut`).
    let guard = PanickingDrop;
    assert_eq!(
        producer
            .submit_timeout(move || drop(guard), timeout)
            .unwrap_err(),
        SubmitTimeoutError::TimedOut
    );

    // Unpin the worker and verify normal execution still works (no poisoned mutex).
    release_tx.send(()).unwrap();
    assert_eq!(blocker.join(), Ok(()));
    assert_eq!(queued.join(), Ok(1));
    assert_eq!(producer.submit(|| 2).unwrap().join(), Ok(2));

    // Shutdown and test rejection via `submit` (`ShuttingDown`).
    executor.shutdown_drain();

    let guard = PanickingDrop;
    assert_eq!(
        producer.submit(move || drop(guard)).unwrap_err(),
        SubmitError::ShuttingDown
    );
    assert_eq!(producer.queue_len(), 0);
}

// High-contention stress test: runs many producer threads against multiple
// workers over a tiny queue capacity (e.g., 2-4), mixing `submit`,
// `try_submit`, `submit_timeout`, fire-and-forget drops, and occasional
// panicking tasks to surface race conditions or missed condition-variable
// notifications before draining cleanly.
#[test]
fn high_contention_mixed_submission_and_panics_stress() {
    let num_workers = 4;
    let num_producers = 8;
    let capacity = 3;
    let attempts_per_producer = 100;
    let timeout = Duration::from_millis(2);
    let executor = Executor::new(num_workers, capacity).unwrap();
    let producer = executor.producer();
    let executed_ok = Arc::new(AtomicUsize::new(0));

    // Phase 1: Spawn producer threads mixing all submission modes, panics, and
    // fire-and-forget handle drops over a tiny bounded queue.
    let mut threads = Vec::with_capacity(num_producers);
    for _ in 0..num_producers {
        let producer = producer.clone();
        let executed_ok = Arc::clone(&executed_ok);

        threads.push(thread::spawn(move || {
            let mut expected_ok = 0usize;
            let mut ok_handles = Vec::new();
            let mut panic_handles = Vec::new();

            for i in 0..attempts_per_producer {
                let should_panic = i % 7 == 0;
                let detach = !should_panic && i % 5 == 0;
                let counter = Arc::clone(&executed_ok);

                let task = move || -> usize {
                    assert!(!should_panic, "stress task panic");
                    counter.fetch_add(1, Ordering::Relaxed);
                    i
                };

                let submitted = match i % 3 {
                    0 => Some(producer.submit(task).unwrap()),
                    1 => producer.try_submit(task).ok(),
                    _ => producer.submit_timeout(task, timeout).ok(),
                };

                if let Some(handle) = submitted {
                    if should_panic {
                        panic_handles.push(handle);
                    } else {
                        expected_ok += 1;
                        if detach {
                            drop(handle);
                        } else {
                            ok_handles.push((i, handle));
                        }
                    }
                }
            }

            for (expected, handle) in ok_handles {
                assert_eq!(handle.join(), Ok(expected));
            }
            for handle in panic_handles {
                assert_eq!(handle.join(), Err(TaskError::Panicked));
            }

            expected_ok
        }));
    }

    // Phase 2: Collect counts from all producers, drain remaining detached tasks,
    // and verify every accepted healthy task executed exactly once.
    let mut total_expected_ok = 0usize;
    for thread in threads {
        total_expected_ok += thread.join().unwrap();
    }

    executor.shutdown_drain();
    assert_eq!(executed_ok.load(Ordering::Acquire), total_expected_ok);
}
