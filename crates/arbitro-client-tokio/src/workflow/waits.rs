//! Suspended steps: parking an instance and what ends its wait.

use bytes::Bytes;
use tracing::{debug, warn};

use arbitro_proto::v2::ingress::pub_delayed_frame::MAX_DELAY_MS;

use super::builder::StepKind;
use super::codec::{encode_park, Due, Task};
use super::suspended::Parked;
use super::worker::{once, Fault, Handled, Worker};
use super::{ResumeContext, StepResult, TimeoutContext};
use crate::workers::call;

impl Worker {
    pub(super) async fn park(
        &self,
        task: &Task<'_>,
        seq: u64,
        state: &[u8],
        timeout_ms: u64,
    ) -> Handled {
        let (id, step) = (task.instance, task.step);
        let msg_id = format!("wf:{id}:park:{step}:{seq}");
        let payload = encode_park(step, state, task.context);
        let park =
            self.publish(self.streams.state, &self.names.park(id), &msg_id, payload).await?;
        if timeout_ms == 0 {
            return Ok(());
        }
        self.end_in(id, Due { step, park, left_ms: timeout_ms }, seq).await
    }

    /// The broker keeps the time, so it runs without this worker. It keeps no
    /// message for longer than its limit: a longer wait takes several.
    async fn end_in(&self, id: &str, due: Due, cause: u64) -> Handled {
        let delay = due.left_ms.min(MAX_DELAY_MS);
        let due = Due { left_ms: due.left_ms - delay, ..due };
        let (subject, msg_id) =
            (self.names.timeout(id), format!("wf:{id}:timeout:{}:{cause}", due.step));
        let sent = self.client.publish_delayed_with_id(
            self.streams.tasks,
            subject.as_bytes(),
            msg_id.as_bytes(),
            Bytes::from(due.encode()),
            delay,
        );
        once(sent.await)?;
        Ok(())
    }

    // ── What ends a wait ────────────────────────────────────────────────

    pub(super) async fn resume(&self, id: &str, event: &[u8]) -> Handled {
        let Some(mut parked) = self.suspended.claim_soon(id).await else {
            warn!(workflow = self.names.as_str(), id, "resumed, but it does not wait");
            return Ok(());
        };
        let result = match self.kind(&parked) {
            Some(StepKind::Suspend { on_resume, .. }) => {
                let context = ResumeContext {
                    name: self.name.clone(),
                    instance_id: id.to_owned(),
                    step_index: parked.step,
                    state: parked.state.clone(),
                    event: event.to_vec(),
                };
                call(on_resume, context).await
            }
            _ => Err(self.nobody_for(&mut parked, "a resume")),
        };
        self.woken(id, parked, result).await
    }

    pub(super) async fn timed_out(&self, id: &str, due: Due, seq: u64) -> Handled {
        if due.left_ms > 0 {
            return self.end_in(id, due, seq).await;
        }
        self.suspended.read_up_to(due.park).await?;
        let Some(mut parked) = self.suspended.claim(id, |parked| due.ends(parked)) else {
            // Resumed in time, as most are.
            return Ok(());
        };
        let result = match self.kind(&parked) {
            Some(StepKind::Suspend { on_timeout: Some(on_timeout), .. }) => {
                let context = TimeoutContext {
                    name: self.name.clone(),
                    instance_id: id.to_owned(),
                    step_index: parked.step,
                    state: parked.state.clone(),
                };
                call(on_timeout, context).await
            }
            _ => Err(self.nobody_for(&mut parked, "its timeout")),
        };
        self.woken(id, parked, result).await
    }

    /// It ends the wait of an instance. One that runs goes on.
    pub(super) async fn cancel(&self, id: &str, seq: u64) -> Handled {
        let park = self.suspended.over(id, |_| true);
        let msg_id = format!("wf:{id}:remove:{seq}");
        self.publish(self.streams.state, &self.names.over(id), &msg_id, Vec::new()).await?;
        if let Some(park) = park {
            self.discard(park).await;
        }
        Ok(())
    }

    fn kind(&self, parked: &Parked) -> Option<&StepKind> {
        self.steps.get(usize::from(parked.step)).map(|step| &step.kind)
    }

    /// No handler will be there the next time either.
    fn nobody_for(&self, parked: &mut Parked, what: &str) -> String {
        parked.failures = self.max_retries;
        format!("nothing handles {what} of step {}", parked.step)
    }

    // ── After it ────────────────────────────────────────────────────────

    /// The wait is over when what comes next is with the broker. Until then
    /// the instance goes on waiting, and its event comes again.
    async fn woken(
        &self,
        id: &str,
        mut parked: Parked,
        result: Result<StepResult, String>,
    ) -> Handled {
        match self.conclude(id, &mut parked, result).await {
            Ok(()) => {
                self.suspended.over(id, |seq| seq == parked.seq);
                self.discard(parked.seq).await;
                Ok(())
            }
            Err(fault) => {
                self.suspended.release(id, parked);
                Err(fault)
            }
        }
    }

    async fn conclude(
        &self,
        id: &str,
        parked: &mut Parked,
        result: Result<StepResult, String>,
    ) -> Handled {
        let advanced = match result {
            Ok(result) => self.advance(id, parked.step, parked.seq, &result).await,
            Err(why) => Err(Fault::Step(why)),
        };
        match advanced {
            Err(Fault::Step(why)) if parked.failures >= self.max_retries => {
                let (step, attempt) = (parked.step, parked.failures);
                let task = Task { instance: id, step, attempt, context: &parked.context };
                self.give_up(&task, parked.seq, &why).await?;
            }
            Err(fault) => {
                parked.failures += u8::from(matches!(fault, Fault::Step(_)));
                return Err(fault);
            }
            Ok(()) => {}
        }
        let msg_id = format!("wf:{id}:remove:{}", parked.seq);
        let payload = parked.seq.to_le_bytes().to_vec();
        self.publish(self.streams.state, &self.names.over(id), &msg_id, payload).await?;
        Ok(())
    }

    /// The others know that it is over. This only makes room.
    async fn discard(&self, park: u64) {
        let stream = self.names.internal("state");
        if let Err(error) = self.client.delete_message(stream.as_bytes(), park).await {
            debug!(workflow = self.names.as_str(), park, %error, "a park that is over stays");
        }
    }
}
