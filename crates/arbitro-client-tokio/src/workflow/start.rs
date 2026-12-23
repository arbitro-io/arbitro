//! Starting a worker: its streams, its subscriptions and its tasks.

use std::sync::Arc;

use arbitro_proto::config::{AckPolicy, DeliverMode, RetentionPolicy};
use arbitro_proto::error::ErrorCode;
use bytes::Bytes;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

use super::builder::WorkflowBuilder;
use super::codec::{Names, COMPENSATION_BIT};
use super::handle::WorkflowHandle;
use super::suspended::Suspended;
use super::worker::{Origin, Streams, Worker};
use crate::client::Client;
use crate::consume::SubscriptionHandle;
use crate::consumer_builder::ConsumerBuilder;
use crate::error::ClientError;
use crate::manage::number_in;
use crate::stream_builder::StreamBuilder;

/// How long a message id counts as seen.
const WINDOW_MS: u32 = 300_000;

type Subscribed = (SubscriptionHandle, Origin);

impl WorkflowBuilder {
    /// Register the workflow and start processing tasks.
    pub async fn start(mut self) -> Result<WorkflowHandle, ClientError> {
        self.check().map_err(ClientError::InvalidConfig)?;
        let names = Names::new(&self.name);
        let worker = Arc::new(Worker {
            streams: open_streams(&self.client, &names).await?,
            client: self.client.clone(),
            names,
            name: self.name.clone(),
            steps: std::mem::take(&mut self.steps),
            max_context_size: self.max_context_size,
            max_retries: self.max_retries,
            suspended: Suspended::new(),
            stop: CancellationToken::new(),
        });
        // Before any task: a resume must find the instances that wait.
        let state = follow_state(&worker).await?;
        let mut subscriptions = self.outside(&worker.names).await?;
        let (group, subject) = (worker.names.internal("workers"), worker.names.tasks());
        let tasks = self.join(worker.streams.tasks, &group, subject.as_bytes()).await?;
        subscriptions.push((tasks, Origin::Tasks));
        Ok(run(worker, state, subscriptions))
    }

    fn check(&mut self) -> Result<(), String> {
        if let Some(mistake) = self.mistake.take() {
            return Err(mistake);
        }
        if self.trigger_subject.is_none() && self.sources.is_empty() {
            return Err("a trigger subject or a source is required".into());
        }
        match self.steps.len() {
            0 => Err("at least one step required".into()),
            n if n < usize::from(COMPENSATION_BIT) => Ok(()),
            n => Err(format!("{n} steps are too many")),
        }
    }

    /// The streams whose messages start instances.
    async fn outside(&self, names: &Names) -> Result<Vec<Subscribed>, ClientError> {
        let mut all = Vec::new();
        if let (Some(subject), Some(stream)) = (&self.trigger_subject, self.trigger_stream_id) {
            let trigger = self.join(stream, &names.internal("trigger"), subject).await?;
            all.push((trigger, Origin::Outside(String::new())));
        }
        for (i, source) in self.sources.iter().enumerate() {
            let stream = number_in(&self.client.get_stream(&source.stream_name).await?)? as u32;
            let group = names.internal(&format!("src_{i}"));
            let messages = self.join(stream, &group, &source.subject).await?;
            all.push((messages, Origin::Outside(format!("-{i}"))));
        }
        Ok(all)
    }

    /// Share the messages with everyone in `group`. All workers use the same
    /// consumer, so none is left behind by one that died. Its settings are
    /// part of its name: a new version may come with others.
    async fn join(
        &self,
        stream: u32,
        group: &str,
        filter: &[u8],
    ) -> Result<SubscriptionHandle, ClientError> {
        let name = format!("{group}_{}x{}", self.max_inflight, self.ack_wait_ms);
        let consumer = ConsumerBuilder::new(name.as_bytes())
            .group(group.as_bytes())
            .filter(filter)
            .ack_policy(AckPolicy::Explicit)
            .max_inflight(self.max_inflight)
            .ack_wait_ms(self.ack_wait_ms);
        let consumer = consumer.create(&self.client, stream).await?;
        self.client.subscribe(stream, consumer, filter).await
    }
}

async fn open_streams(client: &Client, names: &Names) -> Result<Streams, ClientError> {
    let (kept, once_done) = (RetentionPolicy::Limits, RetentionPolicy::WorkQueue);
    let open = |what, filter, retention| open(client, names.internal(what), filter, retention);
    // The user may have given the dead letters limits. Creating a stream that
    // is there would set them back.
    let dead_letters = client.get_stream(names.internal("dlq").as_bytes()).await;
    let dead_letters = match dead_letters {
        Err(ClientError::Broker { code: ErrorCode::StreamNotFound }) => {
            open("dlq", names.dead_letters(), kept).await?
        }
        found => number_in(&found?)? as u32,
    };
    Ok(Streams {
        tasks: open("tasks", names.tasks(), once_done).await?,
        dead_letters,
        state: open("state", names.state(), kept).await?,
    })
}

async fn open(
    client: &Client,
    name: String,
    filter: String,
    retention: RetentionPolicy,
) -> Result<u32, ClientError> {
    let stream = StreamBuilder::new(name.as_bytes())
        .filter(filter.as_bytes())
        .retention(retention)
        .idempotency_window_ms(WINDOW_MS);
    stream.create(client).await
}

/// Nobody acks here: every subscription reads the stream from its start.
async fn follow_state(worker: &Worker) -> Result<SubscriptionHandle, ClientError> {
    let (client, names, stream) = (&worker.client, &worker.names, worker.streams.state);
    let (name, filter) = (names.internal("state"), names.state());
    let consumer = ConsumerBuilder::new(name.as_bytes())
        .filter(filter.as_bytes())
        .ack_policy(AckPolicy::None)
        .deliver_mode(DeliverMode::Fanout);
    let consumer = consumer.create(client, stream).await?;
    let mut state = client.subscribe(stream, consumer, filter.as_bytes()).await?;
    let mark = client.publish_wait(stream, names.mark().as_bytes(), Bytes::new()).await?;
    let mark = number_in(&mark)?;
    worker.suspended.catch_up(names, &mut state, mark).await?;
    client.delete_message(name.as_bytes(), mark).await?;
    Ok(state)
}

fn run(
    worker: Arc<Worker>,
    state: SubscriptionHandle,
    subscriptions: Vec<Subscribed>,
) -> WorkflowHandle {
    let running = TaskTracker::new();
    for (messages, origin) in subscriptions {
        running.spawn(Arc::clone(&worker).serve(messages, origin));
    }
    running.close();
    let (follower, served) = (Arc::clone(&worker), running.clone());
    tokio::spawn(async move {
        tokio::select! {
            () = follower.suspended.follow(&follower.names, state) => {}
            () = served.wait() => {}
        }
    });
    WorkflowHandle::new(worker, running)
}
