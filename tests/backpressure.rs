//! Integration tests for caller-chosen backpressure modes (`try_submit`,
//! `submit`, and `submit_timeout`).

use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

use concurrent_task_executor::{Executor, SubmitTimeoutError, TrySubmitError};

// Verifies that with all workers pinned and the queue filled to capacity,
// `Producer::try_submit` immediately returns `Err(TrySubmitError::QueueFull)`
// without blocking, and succeeds once a worker pops a task and frees a slot.
#[test]
fn try_submit_returns_queue_full_when_at_capacity_and_recovers() {
    let num_workers = 1;
    let capacity = 2;
    let executor = Executor::new(num_workers, capacity).unwrap();
    let producer = executor.producer();
    let (started_tx, started_rx) = mpsc::channel::<()>();
    let (release_tx, release_rx) = mpsc::channel::<()>();

    // Pin the sole worker on a blocker task and wait until it has dequeued it.
    let blocker = producer
        .try_submit(move || {
            started_tx.send(()).unwrap();
            release_rx.recv().unwrap();
        })
        .unwrap();
    started_rx.recv().unwrap();

    // Fill the queue to capacity while the worker is pinned.
    let h1 = producer.try_submit(|| 1).unwrap();
    let h2 = producer.try_submit(|| 2).unwrap();

    // Queue is full, so another non-blocking submission must fail immediately.
    assert_eq!(
        producer.try_submit(|| 3).unwrap_err(),
        TrySubmitError::QueueFull
    );

    // Release the worker and wait for `h1` to finish so a slot is guaranteed free.
    release_tx.send(()).unwrap();
    assert_eq!(blocker.join(), Ok(()));
    assert_eq!(h1.join(), Ok(1));

    // Submission succeeds now that capacity has opened.
    let h3 = producer.try_submit(|| 3).unwrap();
    assert_eq!(h2.join(), Ok(2));
    assert_eq!(h3.join(), Ok(3));

    executor.shutdown_drain();
}

// Verifies that `Producer::submit` blocks on a full queue while all workers
// are pinned, then unblocks cleanly once a worker dequeues a task and
// completes the newly submitted task with `Ok(value)`.
#[test]
fn submit_blocks_when_queue_full_and_unblocks_when_slot_frees() {
    let num_workers = 1;
    let capacity = 1;
    let executor = Executor::new(num_workers, capacity).unwrap();
    let producer = executor.producer();
    let (started_tx, started_rx) = mpsc::channel::<()>();
    let (release_tx, release_rx) = mpsc::channel::<()>();
    let (submitting_tx, submitting_rx) = mpsc::channel::<()>();
    let (submitted_tx, submitted_rx) = mpsc::channel::<()>();

    // Pin the sole worker and wait until it has popped `blocker`.
    let blocker = producer
        .try_submit(move || {
            started_tx.send(()).unwrap();
            release_rx.recv().unwrap();
        })
        .unwrap();
    started_rx.recv().unwrap();

    // Fill the single queue slot so the next blocking `submit` must wait.
    let h1 = producer.try_submit(|| 1).unwrap();

    // Spawn a producer thread that blocks inside `Producer::submit`.
    let producer_clone = producer.clone();
    let submitter = thread::spawn(move || {
        submitting_tx.send(()).unwrap();
        let handle = producer_clone.submit(|| 2).unwrap();
        submitted_tx.send(()).unwrap();
        handle
    });

    // Wait until the submitter thread has started, then verify `submit` stays
    // blocked while the queue remains full.
    submitting_rx.recv().unwrap();
    assert_eq!(
        submitted_rx.recv_timeout(Duration::from_millis(50)),
        Err(mpsc::RecvTimeoutError::Timeout)
    );

    // Release the worker; once it pops `h1`, the blocked `submit` unblocks.
    release_tx.send(()).unwrap();
    assert_eq!(blocker.join(), Ok(()));
    assert_eq!(h1.join(), Ok(1));

    submitted_rx.recv().unwrap();
    let h2 = submitter.join().unwrap();
    assert_eq!(h2.join(), Ok(2));

    executor.shutdown_drain();
}

// Verifies that `Producer::submit_timeout` returns
// `Err(SubmitTimeoutError::TimedOut)` when all workers stay pinned and the
// queue remains full past the deadline.
#[test]
fn submit_timeout_returns_timed_out_when_queue_stays_full() {
    let num_workers = 1;
    let capacity = 1;
    let timeout = Duration::from_millis(50);
    let executor = Executor::new(num_workers, capacity).unwrap();
    let producer = executor.producer();
    let (started_tx, started_rx) = mpsc::channel::<()>();
    let (release_tx, release_rx) = mpsc::channel::<()>();

    // Pin the sole worker and wait until it has popped `blocker`.
    let blocker = producer
        .try_submit(move || {
            started_tx.send(()).unwrap();
            release_rx.recv().unwrap();
        })
        .unwrap();
    started_rx.recv().unwrap();

    // Fill the queue so `submit_timeout` must wait until its deadline expires.
    let h1 = producer.try_submit(|| 1).unwrap();

    let start = Instant::now();
    assert_eq!(
        producer.submit_timeout(|| 2, timeout).unwrap_err(),
        SubmitTimeoutError::TimedOut
    );
    assert!(start.elapsed() >= timeout);

    release_tx.send(()).unwrap();
    assert_eq!(blocker.join(), Ok(()));
    assert_eq!(h1.join(), Ok(1));

    executor.shutdown_drain();
}

// Verifies that `Producer::submit_timeout` with `Duration::ZERO` fails
// immediately with `Err(SubmitTimeoutError::TimedOut)` when the queue is full.
#[test]
fn submit_timeout_zero_duration_fails_immediately_when_full() {
    let num_workers = 1;
    let capacity = 1;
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

    let h1 = producer.try_submit(|| 1).unwrap();

    assert_eq!(
        producer.submit_timeout(|| 2, Duration::ZERO).unwrap_err(),
        SubmitTimeoutError::TimedOut
    );

    release_tx.send(()).unwrap();
    assert_eq!(blocker.join(), Ok(()));
    assert_eq!(h1.join(), Ok(1));

    executor.shutdown_drain();
}

// Verifies that `Producer::submit_timeout` succeeds and delivers `Ok(value)`
// when a pinned worker is released and opens queue capacity before the
// deadline elapses.
#[test]
fn submit_timeout_succeeds_when_slot_opens_before_deadline() {
    let num_workers = 1;
    let capacity = 1;
    let timeout = Duration::from_secs(2);
    let executor = Executor::new(num_workers, capacity).unwrap();
    let producer = executor.producer();
    let (started_tx, started_rx) = mpsc::channel::<()>();
    let (release_tx, release_rx) = mpsc::channel::<()>();
    let (submitting_tx, submitting_rx) = mpsc::channel::<()>();
    let (submitted_tx, submitted_rx) = mpsc::channel::<()>();

    // Pin the sole worker and fill the single queue slot.
    let blocker = producer
        .try_submit(move || {
            started_tx.send(()).unwrap();
            release_rx.recv().unwrap();
        })
        .unwrap();
    started_rx.recv().unwrap();

    let h1 = producer.try_submit(|| 1).unwrap();

    // Spawn a producer thread that blocks inside `submit_timeout`.
    let producer_clone = producer.clone();
    let submitter = thread::spawn(move || {
        submitting_tx.send(()).unwrap();
        let handle = producer_clone.submit_timeout(|| 2, timeout).unwrap();
        submitted_tx.send(()).unwrap();
        handle
    });

    // Confirm it stays blocked while the queue is full, then free a slot well
    // before the 2-second deadline expires.
    submitting_rx.recv().unwrap();
    assert_eq!(
        submitted_rx.recv_timeout(Duration::from_millis(50)),
        Err(mpsc::RecvTimeoutError::Timeout)
    );

    release_tx.send(()).unwrap();
    assert_eq!(blocker.join(), Ok(()));
    assert_eq!(h1.join(), Ok(1));

    submitted_rx.recv().unwrap();
    let h2 = submitter.join().unwrap();
    assert_eq!(h2.join(), Ok(2));

    executor.shutdown_drain();
}
