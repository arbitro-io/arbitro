//! Putting a workflow together.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use super::{ResumeContext, StepContext, StepOutcome, StepResult, TimeoutContext};
use crate::client::Client;

type Answer<T> = Pin<Box<dyn Future<Output = Result<T, String>> + Send>>;
pub(super) type Handler<C, T> = Arc<dyn Fn(C) -> Answer<T> + Send + Sync>;

fn handler<C, T, F, Fut>(f: F) -> Handler<C, T>
where
    F: Fn(C) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<T, String>> + Send + 'static,
{
    Arc::new(move |context| Box::pin(f(context)))
}

pub(super) enum StepKind {
    Normal(Handler<StepContext, StepResult>),
    Suspend {
        run: Handler<StepContext, StepOutcome>,
        on_resume: Handler<ResumeContext, StepResult>,
        on_timeout: Option<Handler<TimeoutContext, StepResult>>,
        timeout_ms: u64,
    },
}

pub(super) struct Step {
    name: Vec<u8>,
    pub kind: StepKind,
    pub compensation: Option<Handler<StepContext, StepResult>>,
}

impl Step {
    pub fn timeout_ms(&self) -> u64 {
        match self.kind {
            StepKind::Normal(_) => 0,
            StepKind::Suspend { timeout_ms, .. } => timeout_ms,
        }
    }
}

/// A source pipes messages from an external stream into this workflow.
pub(super) struct Source {
    pub stream_name: Vec<u8>,
    pub subject: Vec<u8>,
}

/// Fluent builder for workflow registration.
#[must_use]
pub struct WorkflowBuilder {
    pub(super) client: Client,
    pub(super) name: Vec<u8>,
    pub(super) trigger_subject: Option<Vec<u8>>,
    pub(super) trigger_stream_id: Option<u32>,
    pub(super) sources: Vec<Source>,
    pub(super) steps: Vec<Step>,
    pub(super) ack_wait_ms: u32,
    pub(super) max_inflight: u16,
    pub(super) max_context_size: usize,
    pub(super) max_retries: u8,
    /// The first call that made no sense. `start` returns it.
    pub(super) mistake: Option<String>,
}

impl std::fmt::Debug for WorkflowBuilder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WorkflowBuilder")
            .field("name", &String::from_utf8_lossy(&self.name))
            .field("steps", &self.steps.len())
            .finish()
    }
}

impl WorkflowBuilder {
    pub(crate) fn new(client: Client, name: &[u8]) -> Self {
        Self {
            client,
            name: name.to_vec(),
            trigger_subject: None,
            trigger_stream_id: None,
            sources: Vec::new(),
            steps: Vec::new(),
            ack_wait_ms: 30_000,
            max_inflight: 10,
            max_context_size: 256 * 1024,
            max_retries: 3,
            mistake: None,
        }
    }

    // ── What starts an instance ─────────────────────────────────────────

    /// Subject pattern that triggers new workflow instances.
    pub fn trigger(mut self, subject: &[u8]) -> Self {
        self.trigger_subject = Some(subject.to_vec());
        self
    }

    /// Stream to watch for auto-trigger messages.
    /// When set together with `.trigger()`, the workflow will automatically
    /// subscribe to this stream for the trigger subject and create workflow
    /// instances when messages arrive.
    pub fn trigger_stream(mut self, stream_id: u32) -> Self {
        self.trigger_stream_id = Some(stream_id);
        self
    }

    /// Pipe messages from an external stream into this workflow.
    ///
    /// Each message matching `subject` on the given stream creates a new
    /// workflow instance. The message payload becomes the initial context.
    /// Multiple sources can be registered — each creates an independent
    /// internal consumer.
    pub fn source(mut self, stream_name: &[u8], subject: &[u8]) -> Self {
        let (stream_name, subject) = (stream_name.to_vec(), subject.to_vec());
        self.sources.push(Source { stream_name, subject });
        self
    }

    // ── Steps ───────────────────────────────────────────────────────────

    fn add(mut self, name: &[u8], kind: StepKind) -> Self {
        self.steps.push(Step { name: name.to_vec(), kind, compensation: None });
        self
    }

    fn wrong(&mut self, what: String) {
        self.mistake.get_or_insert(what);
    }

    /// Append a step to the pipeline.
    pub fn step<F, Fut>(self, name: &[u8], run: F) -> Self
    where
        F: Fn(StepContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<StepResult, String>> + Send + 'static,
    {
        self.add(name, StepKind::Normal(handler(run)))
    }

    /// Append a suspend step — the handler can return `StepOutcome::Suspend`
    /// to release the worker and wait for an external event or timeout.
    ///
    /// - `run`: called on first entry — returns `Done` or `Suspend`.
    /// - `on_resume`: called when an external event arrives for this instance.
    /// - [`on_timeout`](Self::on_timeout): called when `timeout_ms` pass
    ///   without one. `0` = it waits for ever.
    pub fn suspend_step<FR, FRFut, FE, FEFut>(
        self,
        name: &[u8],
        timeout_ms: u64,
        run: FR,
        on_resume: FE,
    ) -> Self
    where
        FR: Fn(StepContext) -> FRFut + Send + Sync + 'static,
        FRFut: Future<Output = Result<StepOutcome, String>> + Send + 'static,
        FE: Fn(ResumeContext) -> FEFut + Send + Sync + 'static,
        FEFut: Future<Output = Result<StepResult, String>> + Send + 'static,
    {
        let (run, on_resume) = (handler(run), handler(on_resume));
        self.add(name, StepKind::Suspend { run, on_resume, on_timeout: None, timeout_ms })
    }

    /// Set the timeout handler for the most recently added step, which has to
    /// be a suspend step. An instance that times out without one is a dead
    /// letter, and its earlier steps are compensated.
    pub fn on_timeout<F, Fut>(mut self, run: F) -> Self
    where
        F: Fn(TimeoutContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<StepResult, String>> + Send + 'static,
    {
        match self.steps.last_mut().map(|step| &mut step.kind) {
            Some(StepKind::Suspend { on_timeout, .. }) => *on_timeout = Some(handler(run)),
            _ => self.wrong("on_timeout has to follow a suspend_step".into()),
        }
        self
    }

    /// Register a compensation handler for the step called `step_name`.
    ///
    /// When a later step fails for good, the compensations of the steps
    /// before it run one at a time, the last step first. One that fails is
    /// tried again like a step, then it is a dead letter and the rest goes on.
    pub fn compensate<F, Fut>(mut self, step_name: &[u8], run: F) -> Self
    where
        F: Fn(StepContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<StepResult, String>> + Send + 'static,
    {
        match self.steps.iter_mut().rfind(|step| step.name == step_name) {
            Some(step) => step.compensation = Some(handler(run)),
            None => {
                let name = String::from_utf8_lossy(step_name);
                self.wrong(format!("compensate: there is no step {name:?} before it"));
            }
        }
        self
    }

    // ── Limits ──────────────────────────────────────────────────────────

    /// How long a handler may take before another worker gets its message
    /// too (default: 30000).
    pub fn ack_wait_ms(mut self, ms: u32) -> Self {
        self.ack_wait_ms = ms;
        self
    }

    /// How many messages are handled at once, by all workers of this
    /// workflow together (default: 10).
    pub fn max_inflight(mut self, n: u16) -> Self {
        self.max_inflight = n;
        self
    }

    /// Maximum allowed context size in bytes (default: 256 KB). A step whose
    /// result is larger has failed.
    pub fn max_context_size(mut self, bytes: usize) -> Self {
        self.max_context_size = bytes;
        self
    }

    /// How often a handler that fails is called again (default: 3). After
    /// that the task goes to the dead letter stream and the compensations of
    /// the steps before it run.
    pub fn max_retries(mut self, n: u8) -> Self {
        self.max_retries = n;
        self
    }
}
