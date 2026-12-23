//! A worker: takes the messages of its workflow and runs the handlers.
//!
//! Every message a worker sends has an id made of the one that caused it, so
//! handling a message twice sends the same things, and the broker keeps one.
//! A message is acked when everything it causes is with the broker.

use std::sync::Arc;

use bytes::Bytes;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;
use tracing::warn;

use arbitro_proto::error::ErrorCode;

use super::builder::{Handler, Step, StepKind};
use super::codec::{Event, Names, Task, COMPENSATION_BIT};
use super::suspended::Suspended;
use super::{StepContext, StepOutcome, StepResult};
use crate::client::Client;
use crate::consume::message::Message;
use crate::consume::SubscriptionHandle;
use crate::error::{ClientError, RequestResult};
use crate::manage::number_in;

/// Until a message that could not be handled comes again.
const RETRY_MS: u32 = 250;

pub(super) struct Streams {
    pub tasks: u32,
    pub dead_letters: u32,
    pub state: u32,
}

pub(super) struct Worker {
    pub client: Client,
    pub names: Names,
    pub name: Vec<u8>,
    pub streams: Streams,
    pub steps: Vec<Step>,
    pub max_context_size: usize,
    pub max_retries: u8,
    pub suspended: Suspended,
    pub stop: CancellationToken,
}

/// What the messages of a subscription are.
#[derive(Clone)]
pub(super) enum Origin {
    Tasks,
    /// Each starts an instance, whose id ends in this.
    Outside(String),
}

/// Why a message is not done.
pub(super) enum Fault {
    /// The step failed. It is counted, and in the end it is a dead letter.
    Step(String),
    /// Nobody's fault: the message comes again.
    Later(String),
}

impl From<ClientError> for Fault {
    fn from(e: ClientError) -> Self {
        match e {
            // What does not fit into a frame never will.
            ClientError::InvalidConfig(why) => Self::Step(why),
            e => Self::Later(e.to_string()),
        }
    }
}

pub(super) type Handled = Result<(), Fault>;

impl Worker {
    /// Take messages until told to stop, and finish the ones that run then.
    pub async fn serve(self: Arc<Self>, mut from: SubscriptionHandle, origin: Origin) {
        let running = TaskTracker::new();
        loop {
            let msg = tokio::select! {
                biased;
                () = self.stop.cancelled() => break,
                msg = from.recv() => msg,
            };
            let Some(msg) = msg else { break };
            running.spawn(Arc::clone(&self).handle(msg, origin.clone()));
        }
        running.close();
        loop {
            tokio::select! {
                biased;
                () = running.wait() => return,
                // One of the others can have it.
                Some(msg) = from.recv() => msg.nack_delay(RETRY_MS),
            }
        }
    }

    async fn handle(self: Arc<Self>, msg: Message, origin: Origin) {
        let handled = match origin {
            Origin::Tasks => self.react(&msg).await,
            Origin::Outside(end) => {
                let id = format!("{}-{}{end}", msg.stream_id, msg.seq);
                self.begin(&id, msg.data()).await
            }
        };
        match handled {
            Ok(()) => msg.ack(),
            Err(Fault::Step(why) | Fault::Later(why)) => {
                warn!(workflow = self.names.as_str(), seq = msg.seq, why, "again later");
                msg.nack_delay(RETRY_MS);
            }
        }
    }

    /// A message from outside comes again until its instance has begun.
    async fn begin(&self, id: &str, context: &[u8]) -> Handled {
        let begun = begin(&self.client, self.streams.tasks, &self.names, id, context).await;
        Ok(once(begun).map(drop)?)
    }

    async fn react(&self, msg: &Message) -> Handled {
        let seq = msg.seq;
        match self.names.event(msg.subject(), msg.data()) {
            Some(Event::Step(task)) => self.step(&task, seq).await,
            Some(Event::Compensate(task)) => self.compensate(&task, seq).await,
            Some(Event::Resume { id, event }) => self.resume(id, event).await,
            Some(Event::Timeout { id, due }) => self.timed_out(id, due, seq).await,
            Some(Event::Cancel { id }) => self.cancel(id, seq).await,
            None => {
                // It would be the same every time it came.
                let subject = String::from_utf8_lossy(msg.subject());
                warn!(%subject, seq, "not a task of a workflow, dropped");
                Ok(())
            }
        }
    }

    // ── Steps ───────────────────────────────────────────────────────────

    async fn step(&self, task: &Task<'_>, seq: u64) -> Handled {
        let Some(step) = self.steps.get(usize::from(task.step)) else {
            // A newer version of the workflow has it, and a worker of its own.
            return Err(Fault::Later(format!("no step {} here", task.step)));
        };
        if let Err(why) = self.check_size(task.context) {
            return self.give_up(task, seq, &why).await;
        }
        let context = self.context(task);
        let outcome = match &step.kind {
            StepKind::Normal(run) => call(run, context).await.map(StepOutcome::Done),
            StepKind::Suspend { run, .. } => call(run, context).await,
        };
        let handled = match outcome {
            Ok(StepOutcome::Done(result)) => {
                self.advance(task.instance, task.step, seq, &result).await
            }
            Ok(StepOutcome::Suspend { state, timeout_ms }) => {
                let timeout_ms = if timeout_ms > 0 { timeout_ms } else { step.timeout_ms() };
                self.park(task, seq, &state, timeout_ms).await
            }
            Err(why) => Err(Fault::Step(why)),
        };
        match handled {
            Err(Fault::Step(why)) => self.failed(task, seq, &why).await,
            handled => handled,
        }
    }

    fn context(&self, task: &Task<'_>) -> StepContext {
        StepContext {
            name: self.name.clone(),
            instance_id: task.instance.to_owned(),
            step_index: task.index(),
            attempt: task.attempt,
            context: task.context.to_vec(),
        }
    }

    fn check_size(&self, context: &[u8]) -> Result<(), String> {
        let (size, max) = (context.len(), self.max_context_size);
        (size <= max).then_some(()).ok_or_else(|| format!("a context of {size} bytes, over {max}"))
    }

    /// `step` is done: the next one goes on with its result.
    pub(super) async fn advance(
        &self,
        id: &str,
        step: u16,
        cause: u64,
        result: &StepResult,
    ) -> Handled {
        self.check_size(&result.context).map_err(Fault::Step)?;
        let next = step + 1;
        if usize::from(next) == self.steps.len() {
            return Ok(());
        }
        let task = Task { instance: id, step: next, attempt: 0, context: &result.context };
        self.send(&task, cause).await
    }

    // ── Failures ────────────────────────────────────────────────────────

    /// Once more, with an attempt more, or never again.
    async fn failed(&self, task: &Task<'_>, seq: u64, why: &str) -> Handled {
        if task.attempt >= self.max_retries {
            return self.give_up(task, seq, why).await;
        }
        self.send(&Task { attempt: task.attempt + 1, ..*task }, seq).await
    }

    /// Tell it, and undo what was done before.
    pub(super) async fn give_up(&self, task: &Task<'_>, cause: u64, why: &str) -> Handled {
        let Task { instance, step, attempt, .. } = *task;
        warn!(workflow = self.names.as_str(), instance, step, attempt, why, "dead letter");
        let id = format!("wf:{instance}:dlq:{step}:{cause}");
        let letter = task.dead_letter(why);
        self.publish(self.streams.dead_letters, &self.names.dead_letter(task), &id, letter)
            .await?;
        self.undo_before(task, cause).await
    }

    /// One at a time, the last step first: each hands over to the one before.
    async fn undo_before(&self, task: &Task<'_>, cause: u64) -> Handled {
        let mut before = self.steps.iter().take(usize::from(task.index()));
        let Some(step) = before.rposition(|step| step.compensation.is_some()) else {
            return Ok(());
        };
        let step = COMPENSATION_BIT | step as u16;
        self.send(&Task { step, attempt: 0, ..*task }, cause).await
    }

    async fn compensate(&self, task: &Task<'_>, seq: u64) -> Handled {
        let step = self.steps.get(usize::from(task.index()));
        if let Some(undo) = step.and_then(|step| step.compensation.as_ref()) {
            if let Err(why) = call(undo, self.context(task)).await {
                return self.failed(task, seq, &why).await;
            }
        }
        self.undo_before(task, seq).await
    }

    // ── To the broker ───────────────────────────────────────────────────

    async fn send(&self, task: &Task<'_>, cause: u64) -> Handled {
        let Task { instance, step, attempt, .. } = task;
        let id = format!("wf:{instance}:{step}:{attempt}:{cause}");
        let subject = self.names.task(task);
        self.publish(self.streams.tasks, &subject, &id, task.encode()).await?;
        Ok(())
    }

    /// Returns its seq, or 0 when it was already there.
    pub(super) async fn publish(
        &self,
        stream: u32,
        subject: &str,
        id: &str,
        payload: Vec<u8>,
    ) -> Result<u64, ClientError> {
        let (subject, id) = (subject.as_bytes(), id.as_bytes());
        once(self.client.publish_wait_with_id(stream, subject, id, Bytes::from(payload)).await)
    }
}

/// The first task of an instance. Its id is the instance's, so an instance
/// begins once.
pub(super) async fn begin(
    client: &Client,
    tasks: u32,
    names: &Names,
    id: &str,
    context: &[u8],
) -> RequestResult {
    let task = Task { instance: id, step: 0, attempt: 0, context };
    let (subject, msg_id) = (names.task(&task), format!("wf:{id}:0:0"));
    let payload = Bytes::from(task.encode());
    client.publish_wait_with_id(tasks, subject.as_bytes(), msg_id.as_bytes(), payload).await
}

/// One the broker has already is as good as one it has now.
pub(super) fn once(published: RequestResult) -> Result<u64, ClientError> {
    match published {
        Err(ClientError::Broker { code: ErrorCode::IdempotencyDuplicate }) => Ok(0),
        published => number_in(&published?),
    }
}

/// In a task of its own: a handler that panics has failed, its worker has not.
pub(super) async fn call<C, T>(handler: &Handler<C, T>, context: C) -> Result<T, String>
where
    C: Send + 'static,
    T: Send + 'static,
{
    let handler = Arc::clone(handler);
    let called = tokio::spawn(async move { handler(context).await }).await;
    called.unwrap_or_else(|e| Err(why_it_ended(e)))
}

fn why_it_ended(e: tokio::task::JoinError) -> String {
    let Ok(panic) = e.try_into_panic() else {
        return "cancelled".into();
    };
    let said = panic.downcast_ref::<String>().map(String::as_str);
    let said = said.or_else(|| panic.downcast_ref::<&str>().copied());
    format!("panicked: {}", said.unwrap_or("without a word"))
}
