//! Zero-dependency concurrent task executor backed by a bounded FIFO queue and
//! fixed pool of OS worker threads.
//!
//! # Responsibilities
//! - [`Executor`] & [`ShutdownPolicy`]: Single-owner pool lifecycle, worker
//!   thread management, and explicit or RAII `Drop` shutdown semantics.
//! - [`Producer`]: Lightweight, `Clone`-able submission handle supporting
//!   blocking (`submit`), fail-fast (`try_submit`), and deadline-bounded
//!   (`submit_timeout`) backpressure across multiple threads.
//! - [`TaskHandle`]: Single-use typed completion handle for retrieving task
//!   outputs or observing task panics and cancellation.
//! - [`ConfigError`], [`SubmitError`], [`TrySubmitError`],
//!   [`SubmitTimeoutError`], [`TaskError`]: Per-operation error enums with no
//!   impossible variants.
//!
//! # Lifecycle & Data Flow
//! Create an [`Executor`] with [`Executor::new`], mint one or more [`Producer`]
//! handles with [`Executor::producer`], and submit `FnOnce() -> R` closures to
//! receive [`TaskHandle<R>`]s. Worker threads pull tasks in FIFO order outside
//! any shared lock, isolate unwinding panics per task, and send outcomes back
//! through each task's handle. Finish by calling [`Executor::shutdown_drain`]
//! or [`Executor::shutdown_now`] (or let `Drop` apply the configured
//! [`ShutdownPolicy`]).

mod error;
mod executor;
mod producer;
mod queue;
mod task;

pub use error::{ConfigError, SubmitError, SubmitTimeoutError, TaskError, TrySubmitError};
pub use executor::{Executor, ShutdownPolicy};
pub use producer::Producer;
pub use task::TaskHandle;
