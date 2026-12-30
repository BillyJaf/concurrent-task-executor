use std::{error, fmt};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConfigError {
    ZeroWorkers,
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QueueError {
    QueueFull,
    ShuttingDown,
}

impl fmt::Display for QueueError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::QueueFull => write!(f, "queue is full"),
            Self::ShuttingDown => write!(f, "executor is shutting down"),
        }
    }
}

impl error::Error for QueueError {}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SubmitError {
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TrySubmitError {
    QueueFull,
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SubmitTimeoutError {
    TimedOut,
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TaskError {
    Panicked,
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ShutdownError {
    AlreadyDraining,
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
