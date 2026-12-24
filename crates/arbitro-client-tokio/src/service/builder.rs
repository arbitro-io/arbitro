//! Starting a service: its stream, its subscriptions and its tasks.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use arbitro_proto::config::{AckPolicy, DeliverMode, DEFAULT_MAX_INFLIGHT};
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

use super::handlers::Handlers;
use super::replies::Replies;
use super::worker::Worker;
use super::{names, Service};
use crate::client::Client;
use crate::consume::SubscriptionHandle;
use crate::consumer_builder::ConsumerBuilder;
use crate::error::ClientError;
use crate::stream_builder::StreamBuilder;
use crate::unique::unique_id;
use crate::workers::{serve, Group};

/// After that nobody waits for a reply, or for a call to be carried out.
const MAX_AGE_SECS: u64 = 3600;
/// How long a handler may take before another instance gets its request too.
const ACK_WAIT_MS: u32 = 30_000;

/// Builder for creating a Service.
#[derive(Debug)]
pub struct ServiceBuilder {
    client: Client,
    name: String,
    max_inflight: u32,
}

impl ServiceBuilder {
    pub(crate) fn new(client: Client, name: &str) -> Self {
        Self { client, name: name.to_string(), max_inflight: DEFAULT_MAX_INFLIGHT.into() }
    }

    /// How many requests are handled at once, by all instances of the service
    /// together (default: 1000, and so is `0`). At most 65535.
    pub fn max_inflight(mut self, n: u32) -> Self {
        self.max_inflight = n;
        self
    }

    /// Open the service and take requests. All instances of the same name, in
    /// any process, share them.
    pub async fn build(self) -> Result<Service, ClientError> {
        let Self { client, name, max_inflight } = self;
        let max_inflight = u16::try_from(max_inflight).map_err(|_| {
            ClientError::InvalidConfig(format!("max_inflight {max_inflight} is over 65535"))
        })?;
        let (stream, everything) = (names::stream(&name), names::everything(&name));
        let stream_id = StreamBuilder::new(stream.as_bytes())
            .filter(everything.as_bytes())
            .max_age_secs(MAX_AGE_SECS)
            .create(&client)
            .await?;

        let mine = format!("{}{}.", names::replies(&name), unique_id());
        let incoming = own_replies(&client, stream_id, &name, &mine).await?;
        let (group, methods) = (names::workers(&name), format!("{}>", names::methods(&name)));
        let group = Group {
            name: &group,
            filter: methods.as_bytes(),
            max_inflight,
            ack_wait_ms: ACK_WAIT_MS,
        };
        let requests = group.join(&client, stream_id).await?;

        let (replies, handlers) = (Arc::new(Replies::new(mine)), Arc::<Handlers>::default());
        let (stop, running) = (CancellationToken::new(), TaskTracker::new());
        let worker = Arc::new(Worker { service: name.clone(), handlers: Arc::clone(&handlers) });
        let stopped = stop.clone();
        running.spawn(async move {
            serve(requests, &stopped, |msg| Arc::clone(&worker).handle(msg)).await;
        });
        running.close();
        let (taken, stopped) = (Arc::clone(&replies), stop.clone());
        tokio::spawn(async move {
            stopped.run_until_cancelled(taken.take_from(incoming)).await;
            // The client may have closed under it.
            taken.close();
        });
        let streams = Mutex::new(HashMap::from([(name.clone(), stream_id)]));
        Ok(Service { name, stream_id, client, replies, streams, handlers, stop, running })
    }
}

/// All instances use one consumer: one of its own would outlive its instance.
async fn own_replies(
    client: &Client,
    stream: u32,
    service: &str,
    mine: &str,
) -> Result<SubscriptionHandle, ClientError> {
    let (name, all) = (names::repliers(service), format!("{}>", names::replies(service)));
    let consumer = ConsumerBuilder::new(name.as_bytes())
        .filter(all.as_bytes())
        .ack_policy(AckPolicy::Explicit)
        .ack_wait_ms(ACK_WAIT_MS)
        .deliver_mode(DeliverMode::Fanout);
    let consumer = consumer.create(client, stream).await?;
    client.subscribe(stream, consumer, format!("{mine}>").as_bytes()).await
}
