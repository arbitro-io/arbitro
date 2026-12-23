//! What the user of a running workflow holds.

use std::sync::Arc;

use bytes::Bytes;
use tokio_util::task::TaskTracker;

use super::worker::{begin, Worker};
use crate::client::Client;
use crate::error::ClientError;
use crate::unique::unique_id;

/// Handle returned by `WorkflowBuilder::start()`. Dropping it stops the
/// worker like [`stop`](Self::stop).
pub struct WorkflowHandle {
    worker: Arc<Worker>,
    running: TaskTracker,
}

impl WorkflowHandle {
    pub(super) fn new(worker: Arc<Worker>, running: TaskTracker) -> Self {
        Self { worker, running }
    }

    pub fn name(&self) -> &[u8] {
        &self.worker.name
    }

    pub fn task_stream_id(&self) -> u32 {
        self.worker.streams.tasks
    }

    pub fn dlq_stream_id(&self) -> u32 {
        self.worker.streams.dead_letters
    }

    /// Trigger a new workflow instance with an explicit ID.
    ///
    /// The caller chooses the `instance_id` (e.g. a business key like
    /// `"ord_123"`). The same ID can be used by external systems to
    /// address this workflow instance. Within five minutes the same ID again
    /// is `Err(IdempotencyDuplicate)`, and nothing runs twice.
    pub async fn trigger_with_id(
        &self,
        client: &Client,
        instance_id: &str,
        context: &[u8],
    ) -> Result<(), ClientError> {
        let worker = &self.worker;
        begin(client, worker.streams.tasks, &worker.names, instance_id, context).await?;
        Ok(())
    }

    /// Trigger a new workflow instance with an auto-generated ID.
    ///
    /// Returns the generated instance ID so the caller can track
    /// or correlate the workflow instance.
    pub async fn trigger(&self, client: &Client, context: &[u8]) -> Result<String, ClientError> {
        let instance_id = unique_id();
        self.trigger_with_id(client, &instance_id, context).await?;
        Ok(instance_id)
    }

    /// Cancel a workflow instance.
    ///
    /// If the instance is suspended, it is removed from the registry.
    /// If the instance is currently running or doesn't exist, the
    /// cancel message is a no-op (idempotent).
    pub async fn cancel(&self, client: &Client, instance_id: &str) -> Result<(), ClientError> {
        let subject = self.worker.names.cancel(instance_id);
        let msg_id = format!("wf:{instance_id}:cancel:{}", unique_id());
        self.send(client, &subject, &msg_id, Bytes::new()).await
    }

    /// Resume a suspended workflow instance with an external event.
    ///
    /// The worker that gets it calls the `on_resume` handler of the step the
    /// instance waits in. An instance that does not wait within a second is
    /// not resumed.
    pub async fn resume(
        &self,
        client: &Client,
        instance_id: &str,
        event: &[u8],
    ) -> Result<(), ClientError> {
        let subject = self.worker.names.resume(instance_id);
        let msg_id = format!("wf:{instance_id}:resume:{}", unique_id());
        self.send(client, &subject, &msg_id, Bytes::copy_from_slice(event)).await
    }

    async fn send(
        &self,
        client: &Client,
        subject: &str,
        msg_id: &str,
        payload: Bytes,
    ) -> Result<(), ClientError> {
        let (tasks, msg_id) = (self.worker.streams.tasks, msg_id.as_bytes());
        client.publish_wait_with_id(tasks, subject.as_bytes(), msg_id, payload).await?;
        Ok(())
    }

    /// Take no more tasks. The handlers that run are finished: wait for
    /// [`stopped`](Self::stopped) before closing the client.
    pub fn stop(&self) {
        self.worker.stop.cancel();
    }

    /// Resolves when the worker was stopped and its last handler is done.
    pub async fn stopped(&self) {
        self.running.wait().await;
    }
}

impl Drop for WorkflowHandle {
    fn drop(&mut self) {
        self.stop();
    }
}

impl std::fmt::Debug for WorkflowHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WorkflowHandle")
            .field("name", &self.worker.names.as_str())
            .finish()
    }
}
