//! Integration tests for explicit shutdown modes (`shutdown_drain`,
//! `shutdown_now`), blocked-producer unblocking, post-shutdown rejection, and
//! RAII `Drop` policies.

use std::panic;
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicUsize, Ordering},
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

// Verifies that calling `Executor::shutdown_now` from inside a task running on
// the executor's own worker thread does not self-join deadlock: it joins all
// other workers, cancels unstarted queued tasks, detaches the current worker,
// and lets the current task return cleanly.
#[test]
fn shutdown_now_inside_own_worker_joins_other_workers_without_deadlock() {
    let num_workers = 2;
    let queued_count = 3;
    let capacity = queued_count + num_workers;
    let executor = Executor::new(num_workers, capacity).unwrap();
    let producer = executor.producer();
    let inflight_finished = Arc::new(AtomicBool::new(false));
    let (inflight_started_tx, inflight_started_rx) = mpsc::channel::<()>();
    let (inflight_release_tx, inflight_release_rx) = mpsc::channel::<()>();
    let (shutdown_started_tx, shutdown_started_rx) = mpsc::channel::<()>();
    let (shutdown_go_tx, shutdown_go_rx) = mpsc::channel::<()>();

    // Pin worker 1 on an in-flight task that records completion before exiting.
    let inflight_flag = Arc::clone(&inflight_finished);
    let inflight = producer
        .try_submit(move || {
            inflight_started_tx.send(()).unwrap();
            inflight_release_rx.recv().unwrap();
            inflight_flag.store(true, Ordering::Release);
            99_usize
        })
        .unwrap();
    inflight_started_rx.recv().unwrap();

    // Move `executor` into a task running on worker 2.
    let check_flag = Arc::clone(&inflight_finished);
    let shutdown_task = producer
        .try_submit(move || {
            shutdown_started_tx.send(()).unwrap();
            shutdown_go_rx.recv().unwrap();
            executor.shutdown_now();
            // Other workers must have been joined before `shutdown_now` returned.
            assert!(check_flag.load(Ordering::Acquire));
            "stopped"
        })
        .unwrap();
    shutdown_started_rx.recv().unwrap();

    // Queue unstarted tasks behind the two pinned workers.
    let mut queued_handles = Vec::with_capacity(queued_count);
    for i in 0..queued_count {
        queued_handles.push(producer.try_submit(move || i).unwrap());
    }

    // Trigger re-entrant `shutdown_now` on worker 2. Queued tasks cancel
    // immediately while worker 2 waits to join worker 1.
    shutdown_go_tx.send(()).unwrap();
    for handle in queued_handles {
        assert_eq!(handle.join(), Err(TaskError::Cancelled));
    }

    // Release worker 1 so worker 2's join completes and both tasks finish.
    inflight_release_tx.send(()).unwrap();
    assert_eq!(shutdown_task.join(), Ok("stopped"));
    assert_eq!(inflight.join(), Ok(99));
    assert_eq!(
        producer.try_submit(|| ()).unwrap_err(),
        TrySubmitError::ShuttingDown
    );
}

// Verifies that calling `Executor::shutdown_drain` from inside a worker task on
// a multi-worker pool joins the other workers (which drain all queued tasks)
// and detaches the current worker without deadlocking.
#[test]
fn shutdown_drain_inside_own_worker_multi_worker_drains_without_deadlock() {
    let num_workers = 2;
    let queued_count = 4;
    let capacity = queued_count;
    let executor = Executor::new(num_workers, capacity).unwrap();
    let producer = executor.producer();
    let completed = Arc::new(AtomicUsize::new(0));
    let (blocker_started_tx, blocker_started_rx) = mpsc::channel::<()>();
    let (blocker_release_tx, blocker_release_rx) = mpsc::channel::<()>();
    let (shutdown_started_tx, shutdown_started_rx) = mpsc::channel::<()>();
    let (shutdown_go_tx, shutdown_go_rx) = mpsc::channel::<()>();

    // Pin worker 1 so queued tasks remain buffered until `shutdown_drain` starts.
    let blocker = producer
        .try_submit(move || {
            blocker_started_tx.send(()).unwrap();
            blocker_release_rx.recv().unwrap();
        })
        .unwrap();
    blocker_started_rx.recv().unwrap();

    // Move `executor` into a task pinned on worker 2.
    let completed_in_shutdown = Arc::clone(&completed);
    let shutdown_task = producer
        .try_submit(move || {
            shutdown_started_tx.send(()).unwrap();
            shutdown_go_rx.recv().unwrap();
            executor.shutdown_drain();
            // Worker 1 drained every queued task before exiting and being joined.
            assert_eq!(completed_in_shutdown.load(Ordering::Acquire), queued_count);
            "drained"
        })
        .unwrap();
    shutdown_started_rx.recv().unwrap();

    // Fill the queue while both workers are pinned.
    let mut queued_handles = Vec::with_capacity(queued_count);
    for i in 0..queued_count {
        let counter = Arc::clone(&completed);
        queued_handles.push(
            producer
                .try_submit(move || {
                    counter.fetch_add(1, Ordering::AcqRel);
                    i
                })
                .unwrap(),
        );
    }

    // Trigger re-entrant `shutdown_drain` on worker 2 and wait until `Draining`
    // is active, then release worker 1 to drain all queued tasks and exit.
    shutdown_go_tx.send(()).unwrap();
    assert_eq!(
        producer.submit(|| ()).unwrap_err(),
        SubmitError::ShuttingDown
    );
    blocker_release_tx.send(()).unwrap();

    assert_eq!(blocker.join(), Ok(()));
    assert_eq!(shutdown_task.join(), Ok("drained"));
    for (expected, handle) in queued_handles.into_iter().enumerate() {
        assert_eq!(handle.join(), Ok(expected));
    }
    assert_eq!(completed.load(Ordering::Acquire), queued_count);
}

// Verifies that calling `Executor::shutdown_drain` from inside the sole worker
// of a single-worker pool does not deadlock: `shutdown_drain` returns, the
// current task finishes, and the worker loop then drains all remaining queued
// tasks in FIFO order before exiting.
#[test]
fn shutdown_drain_inside_sole_worker_drains_remaining_tasks_after_return() {
    let num_workers = 1;
    let queued_count = 4;
    let capacity = queued_count;
    let executor = Executor::new(num_workers, capacity).unwrap();
    let producer = executor.producer();
    let (started_tx, started_rx) = mpsc::channel::<()>();
    let (go_tx, go_rx) = mpsc::channel::<()>();

    let shutdown_task = producer
        .try_submit(move || {
            started_tx.send(()).unwrap();
            go_rx.recv().unwrap();
            executor.shutdown_drain();
            "done"
        })
        .unwrap();
    started_rx.recv().unwrap();

    let mut queued_handles = Vec::with_capacity(queued_count);
    for i in 0..queued_count {
        queued_handles.push(producer.try_submit(move || i).unwrap());
    }

    go_tx.send(()).unwrap();
    assert_eq!(shutdown_task.join(), Ok("done"));
    for (expected, handle) in queued_handles.into_iter().enumerate() {
        assert_eq!(handle.join(), Ok(expected));
    }
    assert_eq!(
        producer.try_submit(|| ()).unwrap_err(),
        TrySubmitError::ShuttingDown
    );
}

// Verifies that implicitly dropping an `Executor` inside its own worker task
// (normal drop with default `Drain`, normal drop with `Now`, and drop during a
// task panic unwind) does not self-join deadlock and leaves subsequent drained
// tasks in a non-panicking thread state.
#[test]
fn drop_inside_own_worker_avoids_deadlock_across_policies_and_unwind() {
    // 1. Implicit drop with default `ShutdownPolicy::Drain` inside the sole worker.
    {
        let executor = Executor::new(1, 2).unwrap();
        let producer = executor.producer();
        let (started_tx, started_rx) = mpsc::channel::<()>();
        let (go_tx, go_rx) = mpsc::channel::<()>();

        let drop_task = producer
            .try_submit(move || {
                started_tx.send(()).unwrap();
                go_rx.recv().unwrap();
                let _owned = executor;
                "dropped_drain"
            })
            .unwrap();
        started_rx.recv().unwrap();

        let queued = producer.try_submit(|| 101_usize).unwrap();
        go_tx.send(()).unwrap();

        assert_eq!(drop_task.join(), Ok("dropped_drain"));
        assert_eq!(queued.join(), Ok(101));
    }

    // 2. Implicit drop with `ShutdownPolicy::Now` inside the sole worker.
    {
        let executor = Executor::new(1, 2)
            .unwrap()
            .with_drop_policy(ShutdownPolicy::Now);
        let producer = executor.producer();
        let (started_tx, started_rx) = mpsc::channel::<()>();
        let (go_tx, go_rx) = mpsc::channel::<()>();

        let drop_task = producer
            .try_submit(move || {
                started_tx.send(()).unwrap();
                go_rx.recv().unwrap();
                drop(executor);
                "dropped_now"
            })
            .unwrap();
        started_rx.recv().unwrap();

        let queued = producer.try_submit(|| 123_usize).unwrap();
        go_tx.send(()).unwrap();

        assert_eq!(drop_task.join(), Ok("dropped_now"));
        assert_eq!(queued.join(), Err(TaskError::Cancelled));
    }

    // 3. Implicit drop during panic unwind with default `ShutdownPolicy::Drain`
    //    inside the sole worker: the worker catches the panic without aborting
    //    or deadlocking, then drains the queued task with `!thread::panicking()`.
    {
        let executor = Executor::new(1, 2).unwrap();
        let producer = executor.producer();
        let (started_tx, started_rx) = mpsc::channel::<()>();
        let (go_tx, go_rx) = mpsc::channel::<()>();

        let panicking_task = producer
            .try_submit(move || {
                started_tx.send(()).unwrap();
                go_rx.recv().unwrap();
                let _owned = executor;
                panic!("unwind while owning executor");
            })
            .unwrap();
        started_rx.recv().unwrap();

        let queued = producer
            .try_submit(|| {
                assert!(!thread::panicking());
                456_usize
            })
            .unwrap();
        go_tx.send(()).unwrap();

        assert_eq!(panicking_task.join(), Err(TaskError::Panicked));
        assert_eq!(queued.join(), Ok(456));
    }
}
