//! Error types for executor configuration, task submission, execution, and shutdown.
//!
//! # Responsibilities
//! - `ConfigError`: Public error returned by [`Executor::new`](crate::Executor::new)
//!   when given invalid worker pool or queue dimensions.
//! - `SubmitError`, `TrySubmitError`, `SubmitTimeoutError`: Public per-method
//!   submission errors returned by [`Producer::submit`](crate::Producer::submit),
//!   [`Producer::try_submit`](crate::Producer::try_submit), and
//!   [`Producer::submit_timeout`](crate::Producer::submit_timeout).
//! - `TaskError`: Public outcome error returned by
//!   [`TaskHandle::join`](crate::TaskHandle::join) when a task does not yield a value.
//! - `ShutdownError`: Internal (`pub(crate)`) error returned by `BoundedQueue`
//!   when a lifecycle shutdown transition is attempted more than once.
//!
//! # Design Notes
//! Each submission method has its own error enum so callers never have to match
//! on impossible variants (for example, blocking `submit` cannot fail with
//! `QueueFull`, mirroring `std::sync::mpsc`). All error enums use unit variants
//! so they can derive `Debug, Clone, Copy, PartialEq, Eq` alongside `Display`
//! and `std::error::Error`.

use std::{error, fmt};

/// Errors returned when constructing an [`Executor`](crate::Executor) with
/// invalid parameters.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConfigError {
    /// Worker count was `0`; the executor requires at least one worker thread.
    ZeroWorkers,
    /// Queue capacity was `0`; the bounded queue must hold at least one task.
    ZeroQueueCapacity,
}

impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ZeroWorkers => write!(f, "worker count must be greater than zero"),
            Self::ZeroQueueCapacity => write!(f, "queue capacity must be greater than zero"),
        }
    }
}

impl error::Error for ConfigError {}

/// Error returned by blocking [`Producer::submit`](crate::Producer::submit).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SubmitError {
    /// The executor has begun shutting down and no longer accepts new tasks.
    ShuttingDown,
}

impl fmt::Display for SubmitError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ShuttingDown => write!(f, "executor is shutting down"),
        }
    }
}

impl error::Error for SubmitError {}

/// Errors returned by non-blocking [`Producer::try_submit`](crate::Producer::try_submit).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TrySubmitError {
    /// The bounded queue is currently at capacity and cannot accept the task
    /// without blocking.
    QueueFull,
    /// The executor has begun shutting down and no longer accepts new tasks.
    ShuttingDown,
}

impl fmt::Display for TrySubmitError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::QueueFull => write!(f, "task queue is full"),
            Self::ShuttingDown => write!(f, "executor is shutting down"),
        }
    }
}

impl error::Error for TrySubmitError {}

/// Errors returned by deadline-bounded
/// [`Producer::submit_timeout`](crate::Producer::submit_timeout).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SubmitTimeoutError {
    /// The submission deadline elapsed while the bounded queue remained full.
    TimedOut,
    /// The executor has begun shutting down and no longer accepts new tasks.
    ShuttingDown,
}

impl fmt::Display for SubmitTimeoutError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::TimedOut => write!(f, "task submission timed out"),
            Self::ShuttingDown => write!(f, "executor is shutting down"),
        }
    }
}

impl error::Error for SubmitTimeoutError {}

/// Errors returned by [`TaskHandle::join`](crate::TaskHandle::join) when a
/// submitted task does not complete normally.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TaskError {
    /// The task closure panicked while executing on a worker thread.
    Panicked,
    /// The task was discarded before starting (for example, during immediate
    /// shutdown).
    Cancelled,
}

impl fmt::Display for TaskError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Panicked => write!(f, "task panicked"),
            Self::Cancelled => write!(f, "task cancelled"),
        }
    }
}

impl error::Error for TaskError {}

/// Internal errors returned when transitioning `BoundedQueue` out of the
/// running state more than once.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ShutdownError {
    /// The queue has already transitioned to the draining shutdown state.
    AlreadyDraining,
    /// The queue has already transitioned to the immediate-stop shutdown state.
    AlreadyClosed,
}

impl fmt::Display for ShutdownError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::AlreadyDraining => write!(f, "queue already shutdown and draining"),
            Self::AlreadyClosed => write!(f, "queue already shutdown and closed"),
        }
    }
}

impl error::Error for ShutdownError {}

#[cfg(test)]
mod tests {
    use super::*;

    // Verifies that every variant of `ConfigError`, `SubmitError`,
    // `TrySubmitError`, `SubmitTimeoutError`, `TaskError`, and `ShutdownError`
    // formats to a non-empty, human-readable `Display` message.
    #[test]
    fn error_display_messages_are_non_empty_and_descriptive() {
        let cases: [(&dyn fmt::Display, &str); 11] = [
            (
                &ConfigError::ZeroWorkers,
                "worker count must be greater than zero",
            ),
            (
                &ConfigError::ZeroQueueCapacity,
                "queue capacity must be greater than zero",
            ),
            (&SubmitError::ShuttingDown, "executor is shutting down"),
            (&TrySubmitError::QueueFull, "task queue is full"),
            (&TrySubmitError::ShuttingDown, "executor is shutting down"),
            (&SubmitTimeoutError::TimedOut, "task submission timed out"),
            (
                &SubmitTimeoutError::ShuttingDown,
                "executor is shutting down",
            ),
            (&TaskError::Panicked, "task panicked"),
            (&TaskError::Cancelled, "task cancelled"),
            (
                &ShutdownError::AlreadyDraining,
                "queue already shutdown and draining",
            ),
            (
                &ShutdownError::AlreadyClosed,
                "queue already shutdown and closed",
            ),
        ];

        for (err, expected) in cases {
            let rendered = err.to_string();
            assert_ne!(rendered.trim(), "");
            assert_eq!(rendered, expected);
        }
    }

    // Verifies that every error enum implements `std::error::Error` and can be
    // boxed or referenced as `&dyn std::error::Error`.
    #[test]
    fn all_error_types_implement_std_error() {
        fn assert_error(err: &dyn error::Error) {
            assert_ne!(err.to_string(), "");
            assert!(err.source().is_none());
        }

        let errors: Vec<Box<dyn error::Error>> = vec![
            Box::new(ConfigError::ZeroWorkers),
            Box::new(ConfigError::ZeroQueueCapacity),
            Box::new(SubmitError::ShuttingDown),
            Box::new(TrySubmitError::QueueFull),
            Box::new(TrySubmitError::ShuttingDown),
            Box::new(SubmitTimeoutError::TimedOut),
            Box::new(SubmitTimeoutError::ShuttingDown),
            Box::new(TaskError::Panicked),
            Box::new(TaskError::Cancelled),
            Box::new(ShutdownError::AlreadyDraining),
            Box::new(ShutdownError::AlreadyClosed),
        ];

        for err in &errors {
            assert_error(err.as_ref());
        }
    }
}
