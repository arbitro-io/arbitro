//! What a workflow and a service share: joining the workers of a group, taking
//! their messages and calling the handlers of the application.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use arbitro_proto::config::AckPolicy;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

use crate::client::Client;
use crate::consume::message::Message;
use crate::consume::SubscriptionHandle;
use crate::consumer_builder::ConsumerBuilder;
use crate::error::ClientError;

/// Until a message that could not be handled comes again.
pub(crate) const RETRY_MS: u32 = 250;

type Answer<T> = Pin<Box<dyn Future<Output = Result<T, String>> + Send>>;
pub(crate) type Handler<C, T> = Arc<dyn Fn(C) -> Answer<T> + Send + Sync>;

pub(crate) fn handler<C, T, E, F, Fut>(run: F) -> Handler<C, T>
where
    E: ToString,
    F: Fn(C) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<T, E>> + Send + 'static,
{
    Arc::new(move |context| {
        let running = run(context);
        Box::pin(async move { running.await.map_err(|e| e.to_string()) })
    })
}

/// In a task of its own: a handler that panics has failed, its worker has not.
pub(crate) async fn call<C, T>(handler: &Handler<C, T>, context: C) -> Result<T, String>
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

/// Who shares the messages of a stream, and how.
pub(crate) struct Group<'a> {
    pub name: &'a str,
    pub filter: &'a [u8],
    pub max_inflight: u16,
    pub ack_wait_ms: u32,
}

impl Group<'_> {
    /// One consumer for all, named after its settings: a worker that dies
    /// leaves none behind, and a new version may come with others.
    pub async fn join(
        &self,
        client: &Client,
        stream: u32,
    ) -> Result<SubscriptionHandle, ClientError> {
        let name = format!("{}_{}x{}", self.name, self.max_inflight, self.ack_wait_ms);
        let consumer = ConsumerBuilder::new(name.as_bytes())
            .group(self.name.as_bytes())
            .filter(self.filter)
            .ack_policy(AckPolicy::Explicit)
            .max_inflight(self.max_inflight)
            .ack_wait_ms(self.ack_wait_ms);
        let consumer = consumer.create(client, stream).await?;
        client.subscribe(stream, consumer, self.filter).await
    }
}

/// Take messages until told to stop, and finish the ones that run then.
pub(crate) async fn serve<Fut>(
    mut from: SubscriptionHandle,
    stop: &CancellationToken,
    handle: impl Fn(Message) -> Fut,
) where
    Fut: Future<Output = ()> + Send + 'static,
{
    let running = TaskTracker::new();
    loop {
        let msg = tokio::select! {
            biased;
            () = stop.cancelled() => break,
            msg = from.recv() => msg,
        };
        let Some(msg) = msg else { break };
        running.spawn(handle(msg));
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
