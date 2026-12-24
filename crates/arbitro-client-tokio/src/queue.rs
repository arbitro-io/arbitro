//! A work queue in one call: [`Client::queue_subscribe`].

use arbitro_proto::config::{AckPolicy, DeliverMode, DeliverPolicy};
use arbitro_proto::v2::manager::SubjectLimit;

use crate::client::Client;
use crate::consume::SubscriptionHandle;
use crate::error::ClientError;
use crate::manage::number_in;

impl Client {
    /// Join the work queue `queue` of a stream. Each message goes to one of
    /// those that joined.
    ///
    /// ```ignore
    /// // In as many workers as you like:
    /// let mut sub = client.queue_subscribe(stream_id, b"workers", b"orders.>").await?;
    /// while let Some(msg) = sub.recv().await {
    ///     handle(&msg);
    ///     msg.ack();
    /// }
    /// ```
    ///
    /// The queue is a consumer with this name and this group, created by the
    /// first that joins. It outlives its workers and the broker: what one took
    /// and did not ack goes to another. Each queue of a stream gets every
    /// message.
    pub async fn queue_subscribe(
        &self,
        stream_id: u32,
        queue: &[u8],
        filter: &[u8],
    ) -> Result<SubscriptionHandle, ClientError> {
        self.queue_subscribe_with(stream_id, queue, QueueOptions::new().filter(filter))
            .await
    }

    /// [`Client::queue_subscribe`] with [`QueueOptions`].
    pub async fn queue_subscribe_with(
        &self,
        stream_id: u32,
        queue: &[u8],
        opts: QueueOptions,
    ) -> Result<SubscriptionHandle, ClientError> {
        if queue.is_empty() {
            return Err(ClientError::InvalidConfig(
                "a work queue needs a name".into(),
            ));
        }
        let limits: Vec<_> = opts
            .subject_limits
            .iter()
            .map(|(pattern, limit)| SubjectLimit {
                pattern,
                limit: *limit,
            })
            .collect();
        let reply = self
            .create_consumer_with_limits(
                stream_id,
                queue,
                queue,
                // Workers of one queue may listen to different subjects, so
                // the filter goes with the subscription.
                b"",
                opts.max_inflight,
                AckPolicy::Explicit as u8,
                opts.deliver_policy as u8,
                DeliverMode::Queue as u8,
                opts.ack_wait_ms,
                opts.start_seq,
                &limits,
            )
            .await?;
        let consumer_id = number_in(&reply)? as u32;
        self.subscribe(stream_id, consumer_id, &opts.filter).await
    }
}

/// Optional settings for a durable work queue. Start from
/// [`QueueOptions::new`] and set only what you need.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueueOptions {
    pub(crate) filter: Vec<u8>,
    pub(crate) ack_wait_ms: u32,
    pub(crate) max_inflight: u16,
    pub(crate) deliver_policy: DeliverPolicy,
    pub(crate) start_seq: u64,
    pub(crate) subject_limits: Vec<(Vec<u8>, u32)>,
}

impl Default for QueueOptions {
    fn default() -> Self {
        Self {
            // No filter — the queue sees every subject in the stream. The
            // filter lives on the subscription, not the consumer, so two
            // workers on the same queue may narrow differently without ever
            // colliding on consumer config.
            filter: Vec::new(),
            // 0 = broker default redelivery deadline.
            ack_wait_ms: 0,
            // 0 = broker default, 1000.
            max_inflight: 0,
            deliver_policy: DeliverPolicy::All,
            start_seq: 0,
            subject_limits: Vec::new(),
        }
    }
}

impl QueueOptions {
    /// All defaults. Chain setters for the ones you care about.
    pub fn new() -> Self {
        Self::default()
    }

    /// Subject filter for this subscription. `b">"` matches everything.
    ///
    /// Applied per-subscription, so workers sharing a queue can each narrow
    /// to a different slice of the stream.
    pub fn filter(mut self, filter: &[u8]) -> Self {
        self.filter = filter.to_vec();
        self
    }

    /// How long the broker waits for an ack before redelivering the job to
    /// the queue. `0` keeps the broker default.
    ///
    /// Raise it for handlers that legitimately take a long time — otherwise
    /// a slow success looks identical to a crashed worker and the job is
    /// handed to someone else while the first worker is still on it.
    pub fn ack_wait_ms(mut self, ms: u32) -> Self {
        self.ack_wait_ms = ms;
        self
    }

    /// Cap on delivered-but-unacked messages for the whole queue. `0`, the
    /// default, is 1000. This is the queue's backpressure valve.
    pub fn max_inflight(mut self, n: u16) -> Self {
        self.max_inflight = n;
        self
    }

    /// Where the queue starts reading when it is first created. Ignored on
    /// later joins — the durable cursor already exists by then.
    pub fn deliver_policy(mut self, p: DeliverPolicy) -> Self {
        self.deliver_policy = p;
        self
    }

    /// Starting sequence for [`DeliverPolicy::ByStartSeq`].
    pub fn start_seq(mut self, seq: u64) -> Self {
        self.start_seq = seq;
        self
    }

    /// Cap in-flight messages for every subject matching `pattern`. Each
    /// distinct subject keeps its own counter. Multiple calls accumulate.
    pub fn max_subject_inflight(mut self, pattern: &[u8], limit: u32) -> Self {
        self.subject_limits.push((pattern.to_vec(), limit));
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_are_the_permissive_ones() {
        let o = QueueOptions::new();
        assert!(o.filter.is_empty(), "no filter — the queue sees everything");
        assert_eq!(o.ack_wait_ms, 0, "0 defers to the broker default");
        assert_eq!(o.max_inflight, 0, "0 defers to the broker default");
        assert_eq!(o.deliver_policy, DeliverPolicy::All);
        assert_eq!(o.start_seq, 0);
        assert!(o.subject_limits.is_empty());
    }

    /// The point of a value type over a consuming builder: options can be
    /// assembled conditionally and reused.
    #[test]
    fn options_are_a_reusable_value() {
        let base = QueueOptions::new().filter(b"orders.>");

        let mut slow = base.clone();
        slow = slow.ack_wait_ms(120_000);

        assert_eq!(base.ack_wait_ms, 0, "the original is untouched");
        assert_eq!(slow.ack_wait_ms, 120_000);
        assert_eq!(slow.filter, b"orders.>".to_vec(), "shared prefix survives");
    }

    #[test]
    fn subject_limits_accumulate() {
        let o = QueueOptions::new()
            .max_subject_inflight(b"orders.basic.>", 1)
            .max_subject_inflight(b"orders.premium.>", 5);
        assert_eq!(o.subject_limits.len(), 2);
        assert_eq!(o.subject_limits[1].1, 5);
    }
}
