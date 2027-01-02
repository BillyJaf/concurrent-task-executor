//! Integration tests for explicit shutdown modes (`shutdown_drain`,
//! `shutdown_now`), blocked-producer unblocking, post-shutdown rejection, and
//! RAII `Drop` policies.

use std::panic;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
    mpsc,
};
use std::thread;
use std::time::Duration;

use concurrent_task_executor::{
    Executor, ShutdownPolicy, SubmitError, SubmitTimeoutError, TaskError, TrySubmitError,
};

// Verifies that calling `Executor::shutdown_drain` with zero submitted tasks
// (all workers idle on `not_empty`) exits cleanly without lost wakeups.
#[test]
fn shutdown_drain_on_idle_executor_exits_cleanly() {
    let num_workers = 4;
    let capacity = 8;
    let executor = Executor::new(num_workers, capacity).unwrap();

    executor.shutdown_drain();
}

// Verifies that calling `Executor::shutdown_now` with zero submitted tasks
// (all workers idle on `not_empty`) exits cleanly without lost wakeups.
#[test]
fn shutdown_now_on_idle_executor_exits_cleanly() {
    let num_workers = 4;
    let capacity = 8;
    let executor = Executor::new(num_workers, capacity).unwrap();

    executor.shutdown_now();
}

// Verifies that `Executor::shutdown_drain` executes all already-queued tasks
// to completion and fulfils every queued `TaskHandle` with `Ok(value)` before
// returning.
#[test]
fn shutdown_drain_completes_all_queued_tasks() {
    let num_workers = 1;
    let queued_count = 6;
    let capacity = queued_count;
    let executor = Executor::new(num_workers, capacity).unwrap();
    let producer = executor.producer();
    let (started_tx, started_rx) = mpsc::channel::<()>();
    let (release_tx, release_rx) = mpsc::channel::<()>();

    // Pin the sole worker and wait until it has dequeued `blocker`.
    let blocker = producer
        .try_submit(move || {
            started_tx.send(()).unwrap();
            release_rx.recv().unwrap();
        })
        .unwrap();
    started_rx.recv().unwrap();

    // Fill the entire queue so all tasks are waiting when shutdown begins.
    let mut handles = Vec::with_capacity(queued_count);
    for i in 0..queued_count {
        handles.push(producer.try_submit(move || i).unwrap());
    }

    // Start draining on another thread and wait until the queue enters `Draining`
    // (a blocking `submit` on the full queue wakes as soon as `Draining` is set).
    let shutdown_thread = thread::spawn(move || executor.shutdown_drain());
    assert_eq!(
        producer.submit(|| ()).unwrap_err(),
        SubmitError::ShuttingDown
    );

    // Release the worker and let `shutdown_drain` finish every queued task.
    release_tx.send(()).unwrap();
    shutdown_thread.join().unwrap();

    assert_eq!(blocker.join(), Ok(()));
    for (expected, handle) in handles.into_iter().enumerate() {
        assert_eq!(handle.join(), Ok(expected));
    }
}

// Verifies that `Executor::shutdown_now` lets in-flight tasks finish with
// `Ok(value)`, prevents unstarted queued tasks from running, and immediately
// resolves cancelled handles with `Err(TaskError::Cancelled)`.
#[test]
fn shutdown_now_finishes_inflight_and_cancels_queued_tasks() {
    let num_workers = 1;
    let queued_count = 4;
    let capacity = queued_count;
    let executor = Executor::new(num_workers, capacity).unwrap();
    let producer = executor.producer();
    let executed_queued = Arc::new(AtomicUsize::new(0));
    let (started_tx, started_rx) = mpsc::channel::<()>();
    let (release_tx, release_rx) = mpsc::channel::<()>();

    // Pin the worker on an in-flight task returning a known value.
    let inflight = producer
        .try_submit(move || {
            started_tx.send(()).unwrap();
            release_rx.recv().unwrap();
            999
        })
        .unwrap();
    started_rx.recv().unwrap();

    // Buffer unstarted tasks behind the in-flight task.
    let mut queued_handles = Vec::with_capacity(queued_count);
    for i in 0..queued_count {
        let counter = Arc::clone(&executed_queued);
        queued_handles.push(
            producer
                .try_submit(move || {
                    counter.fetch_add(1, Ordering::Relaxed);
                    i
                })
                .unwrap(),
        );
    }

    let shutdown_thread = thread::spawn(move || executor.shutdown_now());

    // Unstarted queued tasks cancel immediately, even while `inflight` is still running.
    for handle in queued_handles {
        assert_eq!(handle.join(), Err(TaskError::Cancelled));
    }

    // Release the in-flight task and verify it finishes cleanly.
    release_tx.send(()).unwrap();
    shutdown_thread.join().unwrap();

    assert_eq!(inflight.join(), Ok(999));
    assert_eq!(executed_queued.load(Ordering::Acquire), 0);
}

// Verifies that producer threads actively blocked in `submit` and
// `submit_timeout` on a full queue wake immediately with
// `Err(SubmitError::ShuttingDown)` / `Err(SubmitTimeoutError::ShuttingDown)`
// when `Executor::shutdown_drain` is initiated.
#[test]
fn shutdown_drain_unblocks_blocked_producers() {
    let num_workers = 1;
    let capacity = 1;
    let timeout = Duration::from_secs(5);
    let executor = Executor::new(num_workers, capacity).unwrap();
    let producer = executor.producer();
    let (started_tx, started_rx) = mpsc::channel::<()>();
    let (release_tx, release_rx) = mpsc::channel::<()>();
    let (submit_ready_tx, submit_ready_rx) = mpsc::channel::<()>();
    let (timeout_ready_tx, timeout_ready_rx) = mpsc::channel::<()>();
    let (done_tx, done_rx) = mpsc::channel::<()>();

    // Pin the worker and fill the single queue slot.
    let blocker = producer
        .try_submit(move || {
            started_tx.send(()).unwrap();
            release_rx.recv().unwrap();
        })
        .unwrap();
    started_rx.recv().unwrap();

    let queued = producer.try_submit(|| 1).unwrap();

    // Spawn two producer threads that block on the full queue.
    let submit_producer = producer.clone();
    let submit_done_tx = done_tx.clone();
    let submit_thread = thread::spawn(move || {
        submit_ready_tx.send(()).unwrap();
        let err = submit_producer.submit(|| 2).unwrap_err();
        submit_done_tx.send(()).unwrap();
        err
    });

    let timeout_producer = producer.clone();
    let timeout_thread = thread::spawn(move || {
        timeout_ready_tx.send(()).unwrap();
        let err = timeout_producer.submit_timeout(|| 3, timeout).unwrap_err();
        done_tx.send(()).unwrap();
        err
    });

    // Wait until both threads have started and confirm both stay blocked.
    submit_ready_rx.recv().unwrap();
    timeout_ready_rx.recv().unwrap();
    assert_eq!(
        done_rx.recv_timeout(Duration::from_millis(50)),
        Err(mpsc::RecvTimeoutError::Timeout)
    );

    // Trigger drain shutdown; both blocked producers must wake immediately
    // before the pinned worker is released.
    let shutdown_thread = thread::spawn(move || executor.shutdown_drain());
    assert_eq!(submit_thread.join().unwrap(), SubmitError::ShuttingDown);
    assert_eq!(
        timeout_thread.join().unwrap(),
        SubmitTimeoutError::ShuttingDown
    );

    release_tx.send(()).unwrap();
    shutdown_thread.join().unwrap();
    assert_eq!(blocker.join(), Ok(()));
    assert_eq!(queued.join(), Ok(1));
}

// Verifies that producer threads actively blocked in `submit` and
// `submit_timeout` on a full queue wake immediately with
// `Err(SubmitError::ShuttingDown)` / `Err(SubmitTimeoutError::ShuttingDown)`
// when `Executor::shutdown_now` is initiated, even while in-flight tasks are
// still running.
#[test]
fn shutdown_now_unblocks_blocked_producers() {
    let num_workers = 1;
    let capacity = 1;
    let timeout = Duration::from_secs(5);
    let executor = Executor::new(num_workers, capacity).unwrap();
    let producer = executor.producer();
    let (started_tx, started_rx) = mpsc::channel::<()>();
    let (release_tx, release_rx) = mpsc::channel::<()>();
    let (submit_ready_tx, submit_ready_rx) = mpsc::channel::<()>();
    let (timeout_ready_tx, timeout_ready_rx) = mpsc::channel::<()>();
    let (done_tx, done_rx) = mpsc::channel::<()>();

    // Pin the worker and fill the single queue slot.
    let blocker = producer
        .try_submit(move || {
            started_tx.send(()).unwrap();
            release_rx.recv().unwrap();
        })
        .unwrap();
    started_rx.recv().unwrap();

    let queued = producer.try_submit(|| 1).unwrap();

    // Spawn two producer threads that block on the full queue.
    let submit_producer = producer.clone();
    let submit_done_tx = done_tx.clone();
    let submit_thread = thread::spawn(move || {
        submit_ready_tx.send(()).unwrap();
        let err = submit_producer.submit(|| 2).unwrap_err();
        submit_done_tx.send(()).unwrap();
        err
    });

    let timeout_producer = producer.clone();
    let timeout_thread = thread::spawn(move || {
        timeout_ready_tx.send(()).unwrap();
        let err = timeout_producer.submit_timeout(|| 3, timeout).unwrap_err();
        done_tx.send(()).unwrap();
        err
    });

    // Wait until both threads have started and confirm both stay blocked.
    submit_ready_rx.recv().unwrap();
    timeout_ready_rx.recv().unwrap();
    assert_eq!(
        done_rx.recv_timeout(Duration::from_millis(50)),
        Err(mpsc::RecvTimeoutError::Timeout)
    );

    // Trigger immediate shutdown while `blocker` is still running.
    let shutdown_thread = thread::spawn(move || executor.shutdown_now());
    assert_eq!(submit_thread.join().unwrap(), SubmitError::ShuttingDown);
    assert_eq!(
        timeout_thread.join().unwrap(),
        SubmitTimeoutError::ShuttingDown
    );
    assert_eq!(queued.join(), Err(TaskError::Cancelled));

    release_tx.send(()).unwrap();
    shutdown_thread.join().unwrap();
    assert_eq!(blocker.join(), Ok(()));
}

// Verifies that submitting through surviving cloned `Producer` handles both
// after shutdown begins (e.g., while a drain is still in-flight) and after
// shutdown finishes returns `SubmitError::ShuttingDown`,
// `TrySubmitError::ShuttingDown`, and `SubmitTimeoutError::ShuttingDown`.
#[test]
fn submissions_after_shutdown_return_shutting_down() {
    let num_workers = 1;
    let capacity = 1;
    let timeout = Duration::from_millis(50);

    // Part 1: Rejections both mid-drain (after shutdown begins) and after drain finishes.
    let drain_executor = Executor::new(num_workers, capacity).unwrap();
    let drain_producer = drain_executor.producer();
    let (started_tx, started_rx) = mpsc::channel::<()>();
    let (release_tx, release_rx) = mpsc::channel::<()>();

    let blocker = drain_producer
        .try_submit(move || {
            started_tx.send(()).unwrap();
            release_rx.recv().unwrap();
        })
        .unwrap();
    started_rx.recv().unwrap();

    let queued = drain_producer.try_submit(|| 1).unwrap();
    let drain_thread = thread::spawn(move || drain_executor.shutdown_drain());

    // Wait until `Draining` is active (while `blocker` is still running).
    assert_eq!(
        drain_producer.submit(|| ()).unwrap_err(),
        SubmitError::ShuttingDown
    );
    assert_eq!(
        drain_producer.try_submit(|| ()).unwrap_err(),
        TrySubmitError::ShuttingDown
    );
    assert_eq!(
        drain_producer.submit_timeout(|| (), timeout).unwrap_err(),
        SubmitTimeoutError::ShuttingDown
    );

    release_tx.send(()).unwrap();
    drain_thread.join().unwrap();
    assert_eq!(blocker.join(), Ok(()));
    assert_eq!(queued.join(), Ok(1));

    // Confirm rejections persist after `shutdown_drain` completes.
    assert_eq!(
        drain_producer.submit(|| ()).unwrap_err(),
        SubmitError::ShuttingDown
    );
    assert_eq!(
        drain_producer.try_submit(|| ()).unwrap_err(),
        TrySubmitError::ShuttingDown
    );
    assert_eq!(
        drain_producer.submit_timeout(|| (), timeout).unwrap_err(),
        SubmitTimeoutError::ShuttingDown
    );

    // Part 2: Rejections after `shutdown_now` finishes.
    let now_executor = Executor::new(num_workers, capacity).unwrap();
    let now_producer = now_executor.producer();
    now_executor.shutdown_now();

    assert_eq!(
        now_producer.submit(|| ()).unwrap_err(),
        SubmitError::ShuttingDown
    );
    assert_eq!(
        now_producer.try_submit(|| ()).unwrap_err(),
        TrySubmitError::ShuttingDown
    );
    assert_eq!(
        now_producer.submit_timeout(|| (), timeout).unwrap_err(),
        SubmitTimeoutError::ShuttingDown
    );
}

// Verifies that dropping an `Executor` without calling an explicit shutdown
// method defaults to `ShutdownPolicy::Drain`, completing all queued tasks and
// joining all worker threads.
#[test]
fn drop_defaults_to_draining_queued_tasks() {
    let num_workers = 1;
    let queued_count = 4;
    let capacity = queued_count;
    let executor = Executor::new(num_workers, capacity).unwrap();
    let producer = executor.producer();
    let completed = Arc::new(AtomicUsize::new(0));
    let (started_tx, started_rx) = mpsc::channel::<()>();
    let (release_tx, release_rx) = mpsc::channel::<()>();

    let blocker = producer
        .try_submit(move || {
            started_tx.send(()).unwrap();
            release_rx.recv().unwrap();
        })
        .unwrap();
    started_rx.recv().unwrap();

    let mut handles = Vec::with_capacity(queued_count);
    for i in 0..queued_count {
        let counter = Arc::clone(&completed);
        handles.push(
            producer
                .try_submit(move || {
                    counter.fetch_add(1, Ordering::Relaxed);
                    i
                })
                .unwrap(),
        );
    }

    // Drop `executor` on another thread and wait until `Drop` starts draining.
    let drop_thread = thread::spawn(move || drop(executor));
    assert_eq!(
        producer.submit(|| ()).unwrap_err(),
        SubmitError::ShuttingDown
    );

    release_tx.send(()).unwrap();
    drop_thread.join().unwrap();

    // By the time `drop(executor)` returns, all workers are joined and work is done.
    assert_eq!(completed.load(Ordering::Acquire), queued_count);
    assert_eq!(blocker.join(), Ok(()));
    for (expected, handle) in handles.into_iter().enumerate() {
        assert_eq!(handle.join(), Ok(expected));
    }
}

// Verifies that configuring `Executor::with_drop_policy(ShutdownPolicy::Now)`
// cancels unstarted queued tasks (`Err(TaskError::Cancelled)`) while finishing
// in-flight tasks when the executor is dropped.
#[test]
fn drop_with_now_policy_cancels_queued_tasks() {
    let num_workers = 1;
    let queued_count = 4;
    let capacity = queued_count;
    let executor = Executor::new(num_workers, capacity)
        .unwrap()
        .with_drop_policy(ShutdownPolicy::Now);
    let producer = executor.producer();
    let executed_queued = Arc::new(AtomicUsize::new(0));
    let (started_tx, started_rx) = mpsc::channel::<()>();
    let (release_tx, release_rx) = mpsc::channel::<()>();

    let inflight = producer
        .try_submit(move || {
            started_tx.send(()).unwrap();
            release_rx.recv().unwrap();
            77
        })
        .unwrap();
    started_rx.recv().unwrap();

    let mut queued_handles = Vec::with_capacity(queued_count);
    for i in 0..queued_count {
        let counter = Arc::clone(&executed_queued);
        queued_handles.push(
            producer
                .try_submit(move || {
                    counter.fetch_add(1, Ordering::Relaxed);
                    i
                })
                .unwrap(),
        );
    }

    let drop_thread = thread::spawn(move || drop(executor));

    for handle in queued_handles {
        assert_eq!(handle.join(), Err(TaskError::Cancelled));
    }

    release_tx.send(()).unwrap();
    drop_thread.join().unwrap();

    assert_eq!(inflight.join(), Ok(77));
    assert_eq!(executed_queued.load(Ordering::Acquire), 0);
}

// Verifies that `Executor::set_drop_policy` updates the active drop policy
// (switching between `Drain` and `Now`) and that the updated policy is applied
// when the executor is dropped.
#[test]
fn set_drop_policy_overrides_drop_behaviour() {
    let num_workers = 1;
    let capacity = 2;

    // Override default `Drain` -> `Now`.
    {
        let mut executor = Executor::new(num_workers, capacity).unwrap();
        executor.set_drop_policy(ShutdownPolicy::Now);
        let producer = executor.producer();
        let (started_tx, started_rx) = mpsc::channel::<()>();
        let (release_tx, release_rx) = mpsc::channel::<()>();

        let inflight = producer
            .try_submit(move || {
                started_tx.send(()).unwrap();
                release_rx.recv().unwrap();
                10
            })
            .unwrap();
        started_rx.recv().unwrap();

        let queued = producer.try_submit(|| 20).unwrap();
        let drop_thread = thread::spawn(move || drop(executor));

        assert_eq!(queued.join(), Err(TaskError::Cancelled));
        release_tx.send(()).unwrap();
        drop_thread.join().unwrap();
        assert_eq!(inflight.join(), Ok(10));
    }

    // Override `Now` -> `Drain`.
    {
        let mut executor = Executor::new(num_workers, capacity)
            .unwrap()
            .with_drop_policy(ShutdownPolicy::Now);
        executor.set_drop_policy(ShutdownPolicy::Drain);
        let producer = executor.producer();
        let (started_tx, started_rx) = mpsc::channel::<()>();
        let (release_tx, release_rx) = mpsc::channel::<()>();

        let inflight = producer
            .try_submit(move || {
                started_tx.send(()).unwrap();
                release_rx.recv().unwrap();
                10
            })
            .unwrap();
        started_rx.recv().unwrap();

        let h1 = producer.try_submit(|| 20).unwrap();
        let h2 = producer.try_submit(|| 30).unwrap();
        let drop_thread = thread::spawn(move || drop(executor));

        assert_eq!(
            producer.submit(|| ()).unwrap_err(),
            SubmitError::ShuttingDown
        );
        release_tx.send(()).unwrap();
        drop_thread.join().unwrap();

        assert_eq!(inflight.join(), Ok(10));
        assert_eq!(h1.join(), Ok(20));
        assert_eq!(h2.join(), Ok(30));
    }
}

// Verifies RAII cleanup during stack unwinding: dropping an `Executor` due to
// a panic inside `catch_unwind` cleanly stops and joins worker threads without
// double-panicking.
#[test]
fn drop_during_panic_unwind_joins_workers_safely() {
    let num_workers = 1;
    let capacity = 1;
    let completed = Arc::new(AtomicUsize::new(0));
    let (started_tx, started_rx) = mpsc::channel::<()>();
    let (release_tx, release_rx) = mpsc::channel::<()>();

    let completed_in_task = Arc::clone(&completed);
    let mut unblocker: Option<thread::JoinHandle<()>> = None;

    let result = panic::catch_unwind(panic::AssertUnwindSafe(|| {
        let executor = Executor::new(num_workers, capacity).unwrap();
        let producer = executor.producer();

        let _blocker = producer
            .try_submit(move || {
                started_tx.send(()).unwrap();
                release_rx.recv().unwrap();
            })
            .unwrap();
        started_rx.recv().unwrap();

        let _queued = producer
            .try_submit(move || {
                completed_in_task.fetch_add(1, Ordering::Relaxed);
            })
            .unwrap();

        // Wait until `Executor::drop` begins during unwinding, then release `blocker`
        // so `Drop` (defaulting to `Drain`) finishes the queued task and joins cleanly.
        let watcher = producer.clone();
        unblocker = Some(thread::spawn(move || {
            assert_eq!(
                watcher.submit(|| ()).unwrap_err(),
                SubmitError::ShuttingDown
            );
            release_tx.send(()).unwrap();
        }));

        panic!("simulated panic before explicit shutdown");
    }));

    assert!(result.is_err());
    unblocker.unwrap().join().unwrap();
    assert_eq!(completed.load(Ordering::Acquire), 1);
}
