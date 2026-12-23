//! Workflow orchestration — client-side linear pipelines over streams.
//!
//! A workflow is a chain of steps. The broker has NO workflow-specific
//! code — everything uses streams, consumer groups, publish with msg_id,
//! ack/nack.
//!
//! ```ignore
//! let wf = client.workflow(b"order-process")
//!     .trigger(b"orders.created")
//!     .trigger_stream(orders_stream_id) // auto-subscribe to trigger subject
//!     .step(b"validate", |ctx| async { Ok(StepResult { context: ctx.context }) })
//!     .step(b"charge",   |ctx| async { Ok(StepResult { context: ctx.context }) })
//!     .start().await?;
//!
//! // Trigger an instance
//! wf.trigger(&client, b"initial context").await?;
//! ```
//!
//! # What is promised
//!
//! An instance outlives its worker, and the broker if that keeps its data on
//! disk. Every step runs **at least once**: a worker that dies before it
//! acks, or a handler that takes longer than `ack_wait_ms`, makes it run
//! again. So handlers have to bear being called twice for the same step.
//!
//! A handler that returns `Err` or panics is called again, `max_retries`
//! times. Then the task goes to the stream `_wf_{name}_dlq`, and the steps
//! before it are compensated.

mod builder;
mod codec;
mod handle;
#[cfg(feature = "json")]
mod json;
mod start;
mod suspended;
mod waits;
mod worker;

pub use builder::WorkflowBuilder;
pub use handle::WorkflowHandle;

/// Result returned by a step handler.
#[derive(Debug, Clone)]
pub struct StepResult {
    pub context: Vec<u8>,
}

/// Context passed to a step handler.
#[derive(Debug, Clone)]
pub struct StepContext {
    pub name: Vec<u8>,
    pub instance_id: String,
    pub step_index: u16,
    pub attempt: u8,
    pub context: Vec<u8>,
}

/// Outcome returned by a step handler.
#[derive(Debug, Clone)]
pub enum StepOutcome {
    /// Proceed to the next step (or finish if this is the last step).
    Done(StepResult),
    /// Suspend execution — release the worker slot and wait for an
    /// external event or timeout.
    Suspend {
        /// Opaque state to persist while suspended. Passed back to the
        /// resume / timeout handler.
        state: Vec<u8>,
        /// Timeout in milliseconds. When elapsed, the `on_timeout`
        /// handler is invoked. 0 = the one the step was added with.
        timeout_ms: u64,
    },
}

/// Context passed to a resume handler when a suspended step receives
/// an external event.
#[derive(Debug, Clone)]
pub struct ResumeContext {
    pub name: Vec<u8>,
    pub instance_id: String,
    pub step_index: u16,
    /// State persisted by the `run` handler when it suspended.
    pub state: Vec<u8>,
    /// Payload of the external event that triggered the resume.
    pub event: Vec<u8>,
}

/// Context passed to a timeout handler when a suspended step times out.
#[derive(Debug, Clone)]
pub struct TimeoutContext {
    pub name: Vec<u8>,
    pub instance_id: String,
    pub step_index: u16,
    /// State persisted by the `run` handler when it suspended.
    pub state: Vec<u8>,
}
