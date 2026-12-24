//! Consumers: what remembers how far a reader got.

use arbitro_proto::config::{AckPolicy, DEFAULT_MAX_INFLIGHT};
use arbitro_proto::error::ErrorCode;
use arbitro_proto::v2::cold::{
    self, ConsumerStats, CreateConsumer, DeleteConsumer, GetConsumer, ListConsumers, PauseConsumer,
    ResumeConsumer,
};
use arbitro_proto::v2::manager::SubjectLimit;

use super::number_in;
use crate::client::Client;
use crate::error::{ClientError, RequestResult};

impl Client {
    /// Create a consumer. [`ConsumerBuilder`](crate::ConsumerBuilder) does the
    /// same with a name for every argument, and checks them.
    ///
    /// `group` must not be empty, the broker refuses that. The builder has a
    /// default for it. A `max_inflight` of `0` is 1000.
    #[allow(clippy::too_many_arguments)]
    pub async fn create_consumer(
        &self,
        stream_id: u32,
        name: &[u8],
        group: &[u8],
        subject: &[u8],
        max_inflight: u16,
        ack_policy: u8,
        deliver_policy: u8,
        deliver_mode: u8,
        ack_wait_ms: u32,
        start_seq: u64,
    ) -> RequestResult {
        self.create_consumer_with_limits(
            stream_id,
            name,
            group,
            subject,
            max_inflight,
            ack_policy,
            deliver_policy,
            deliver_mode,
            ack_wait_ms,
            start_seq,
            &[],
        )
        .await
    }

    /// [`Client::create_consumer`] with a limit per subject: how many messages
    /// of each subject that matches `pattern` may be delivered and not acked.
    /// Wildcards (`*`, `>`) are allowed.
    ///
    /// Only with `AckPolicy::Explicit`. The broker drops them otherwise.
    #[allow(clippy::too_many_arguments)]
    pub async fn create_consumer_with_limits(
        &self,
        stream_id: u32,
        name: &[u8],
        group: &[u8],
        subject: &[u8],
        max_inflight: u16,
        ack_policy: u8,
        deliver_policy: u8,
        deliver_mode: u8,
        ack_wait_ms: u32,
        start_seq: u64,
        subject_limits: &[SubjectLimit<'_>],
    ) -> RequestResult {
        let body = CreateConsumer {
            stream_id,
            name: name.to_vec(),
            group: group.to_vec(),
            subject: subject.to_vec(),
            max_inflight: window(max_inflight, ack_policy),
            ack_policy,
            deliver_policy,
            deliver_mode,
            ack_wait_ms,
            start_seq,
            subject_limits: owned(subject_limits),
            max_nack: None,
        };
        self.inner.ask(&body).await
    }

    /// [`Client::create_consumer`] that tells whether the consumer is new.
    /// `Ok(false)`: it was there with this very configuration. With another
    /// one it stays as it is, and the answer is `InvalidConsumerConfig`.
    #[allow(clippy::too_many_arguments)]
    pub async fn upsert_consumer(
        &self,
        stream_id: u32,
        name: &[u8],
        group: &[u8],
        subject: &[u8],
        max_inflight: u16,
        ack_policy: u8,
        deliver_policy: u8,
        deliver_mode: u8,
        ack_wait_ms: u32,
        start_seq: u64,
    ) -> Result<bool, ClientError> {
        let new = !self.consumer_exists(stream_id, name).await?;
        self.create_consumer(
            stream_id,
            name,
            group,
            subject,
            max_inflight,
            ack_policy,
            deliver_policy,
            deliver_mode,
            ack_wait_ms,
            start_seq,
        )
        .await?;
        Ok(new)
    }

    /// Delete a consumer. Its subscriptions end.
    pub async fn delete_consumer(&self, consumer_id: u32) -> RequestResult {
        let reply = self.inner.ask(&DeleteConsumer { consumer_id }).await?;
        // Not before: a refused one is still there, and delivers.
        self.inner.subscriptions.remove_consumer(consumer_id);
        Ok(reply)
    }

    /// Deliver nothing to a consumer until [`Client::resume_consumer`].
    pub async fn pause_consumer(&self, consumer_id: u32) -> RequestResult {
        self.inner.ask(&PauseConsumer { consumer_id }).await
    }

    pub async fn resume_consumer(&self, consumer_id: u32) -> RequestResult {
        self.inner.ask(&ResumeConsumer { consumer_id }).await
    }

    pub async fn get_consumer(&self, stream_id: u32, name: &[u8]) -> RequestResult {
        let name = name.to_vec();
        self.inner.ask(&GetConsumer { stream_id, name }).await
    }

    /// Is there a consumer with this name on this stream? `false` also when
    /// there is no such stream.
    pub async fn consumer_exists(&self, stream_id: u32, name: &[u8]) -> Result<bool, ClientError> {
        match self.get_consumer(stream_id, name).await {
            Ok(_) => Ok(true),
            Err(ClientError::Broker {
                code: ErrorCode::ConsumerNotFound | ErrorCode::StreamNotFound,
            }) => Ok(false),
            Err(e) => Err(e),
        }
    }

    pub async fn list_consumers(&self, stream_id: u32, offset: u32, limit: u32) -> RequestResult {
        let body = ListConsumers {
            stream_id,
            offset,
            limit,
        };
        self.inner.ask(&body).await
    }

    /// How many messages were delivered to this consumer and are not acked.
    /// Asks the broker, which does not have to search for it.
    pub async fn get_pending(&self, consumer_id: u32) -> Result<u64, ClientError> {
        number_in(&self.inner.ask(&ConsumerStats { consumer_id }).await?)
    }
}

/// `0` was no limit up to broker 0.8.0: with acks it is never sent.
pub(crate) fn window(max_inflight: u16, ack_policy: u8) -> u16 {
    match max_inflight {
        0 if ack_policy != AckPolicy::None as u8 => DEFAULT_MAX_INFLIGHT,
        asked => asked,
    }
}

/// As the body of a request holds them.
pub(crate) fn owned(limits: &[SubjectLimit<'_>]) -> Vec<cold::SubjectLimit> {
    limits
        .iter()
        .map(|l| cold::SubjectLimit {
            pattern: l.pattern.to_vec(),
            limit: l.limit,
        })
        .collect()
}
