//! Create a consumer with a name for every setting.
//!
//! ```ignore
//! use arbitro_client_tokio::{AckPolicy, ConsumerBuilder};
//!
//! let consumer_id = ConsumerBuilder::new(b"isolation_tester")
//!     .filter(b">")
//!     .max_inflight(10_000)
//!     .ack_policy(AckPolicy::Explicit)
//!     .max_subject_inflight(b"orders.basic.>", 1)
//!     .ack_wait_ms(30_000)
//!     .create(&client, stream_id)
//!     .await?;
//! ```
//!
//! What makes no sense is [`ClientError::InvalidConfig`], before anything is
//! sent. The broker would take some of it and not do it: a limit on what may
//! be in flight, say, on a consumer that never acks.

use arbitro_proto::config::{AckPolicy, DeliverMode, DeliverPolicy};
use arbitro_proto::v2::cold::CreateConsumer;
use arbitro_proto::v2::manager::SubjectLimit;

use crate::client::Client;
use crate::error::ClientError;
use crate::manage::consumers::{owned, window};
use crate::manage::number_in;

/// Set what you need, and end with [`Self::create`].
#[derive(Debug)]
pub struct ConsumerBuilder<'a> {
    name: &'a [u8],
    group: &'a [u8],
    stream_name: &'a [u8],
    filter: &'a [u8],
    max_inflight: u16,
    ack_policy: Option<AckPolicy>,
    deliver_policy: DeliverPolicy,
    deliver_mode: DeliverMode,
    ack_wait_ms: u32,
    start_seq: u64,
    subject_limits: Vec<SubjectLimit<'a>>,
}

impl<'a> ConsumerBuilder<'a> {
    /// For the consumer named `name`: every subject, from the first message
    /// on, [`DeliverMode::Queue`], no limit but [`Self::max_inflight`].
    /// [`Self::ack_policy`] has no default, it has to be set.
    pub fn new(name: &'a [u8]) -> Self {
        Self {
            name,
            group: b"",
            stream_name: b"",
            filter: b"",
            max_inflight: 0,
            ack_policy: None,
            deliver_policy: DeliverPolicy::All,
            deliver_mode: DeliverMode::Queue,
            ack_wait_ms: 0,
            start_seq: 0,
            subject_limits: Vec::new(),
        }
    }

    /// Consumers of a stream with the same group share its messages. Not set
    /// or empty: the name of the consumer, or else [`Self::stream_name`].
    pub fn group(mut self, group: &'a [u8]) -> Self {
        self.group = group;
        self
    }

    /// The group of a consumer that has neither a group nor a name.
    pub fn stream_name(mut self, stream_name: &'a [u8]) -> Self {
        self.stream_name = stream_name;
        self
    }

    /// The subjects it gets. `b">"` is all of them.
    pub fn filter(mut self, filter: &'a [u8]) -> Self {
        self.filter = filter;
        self
    }

    /// How many messages may be delivered and not acked. Only with
    /// [`AckPolicy::Explicit`]. `0`, the default, is 1000.
    pub fn max_inflight(mut self, v: u16) -> Self {
        self.max_inflight = v;
        self
    }

    /// `Explicit`: a message that is not acked is delivered again. `None`: a
    /// message is delivered once, and forgotten.
    pub fn ack_policy(mut self, v: AckPolicy) -> Self {
        self.ack_policy = Some(v);
        self
    }

    pub fn deliver_policy(mut self, v: DeliverPolicy) -> Self {
        self.deliver_policy = v;
        self
    }

    /// [`DeliverMode::Queue`], the default in every client: a message goes to
    /// one of the group. [`DeliverMode::Fanout`]: everyone gets every message,
    /// whatever the group.
    pub fn deliver_mode(mut self, v: DeliverMode) -> Self {
        self.deliver_mode = v;
        self
    }

    /// After how long without an ack a message is delivered again. Only with
    /// [`AckPolicy::Explicit`].
    pub fn ack_wait_ms(mut self, v: u32) -> Self {
        self.ack_wait_ms = v;
        self
    }

    /// Where [`DeliverPolicy::ByStartSeq`] starts.
    pub fn start_seq(mut self, v: u64) -> Self {
        self.start_seq = v;
        self
    }

    /// How many messages of each subject that matches `pattern` may be
    /// delivered and not acked. With `notif.user.>` and `1`, a thousand users
    /// may have one each. `0` is no limit. Can be called again for other
    /// patterns. Only with [`AckPolicy::Explicit`].
    pub fn max_subject_inflight(mut self, pattern: &'a [u8], limit: u32) -> Self {
        self.subject_limits.push(SubjectLimit { pattern, limit });
        self
    }

    /// Create the consumer. Returns its `consumer_id`.
    pub async fn create(self, client: &Client, stream_id: u32) -> Result<u32, ClientError> {
        let reply = client.inner.ask(&self.request(stream_id)?).await?;
        Ok(number_in(&reply)? as u32)
    }

    fn request(&self, stream_id: u32) -> Result<CreateConsumer, ClientError> {
        let ack_policy = self.checked_ack_policy().map_err(refuse)?;
        Ok(CreateConsumer {
            stream_id,
            name: self.name.to_vec(),
            group: self.resolved_group().map_err(refuse)?.to_vec(),
            subject: self.filter.to_vec(),
            max_inflight: window(self.max_inflight, ack_policy as u8),
            ack_policy: ack_policy as u8,
            deliver_policy: self.deliver_policy as u8,
            deliver_mode: self.deliver_mode as u8,
            ack_wait_ms: self.ack_wait_ms,
            start_seq: self.start_seq,
            subject_limits: owned(&self.subject_limits),
            max_nack: None,
        })
    }

    fn checked_ack_policy(&self) -> Result<AckPolicy, &'static str> {
        let policy = self.ack_policy.ok_or(
            "ack_policy must be set, AckPolicy::None or AckPolicy::Explicit: there is no safe \
             default",
        )?;
        let acks = policy == AckPolicy::Explicit;
        if !acks && self.max_inflight != 0 {
            return Err("max_inflight requires AckPolicy::Explicit");
        }
        if !acks && !self.subject_limits.is_empty() {
            return Err("max_subject_inflight requires AckPolicy::Explicit");
        }
        if !acks && self.ack_wait_ms != 0 {
            return Err("ack_wait_ms requires AckPolicy::Explicit");
        }
        if self.deliver_policy == DeliverPolicy::ByStartSeq && self.start_seq == 0 {
            return Err("DeliverPolicy::ByStartSeq requires start_seq > 0");
        }
        Ok(policy)
    }

    /// The same in every client. The broker has no default, and refuses an
    /// empty one.
    fn resolved_group(&self) -> Result<&'a [u8], &'static str> {
        [self.group, self.name, self.stream_name]
            .into_iter()
            .find(|g| !g.is_empty())
            .ok_or("a queue group is needed: set a group, a consumer name or a stream name")
    }
}

fn refuse(why: &str) -> ClientError {
    ClientError::InvalidConfig(why.into())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn acking(name: &[u8]) -> ConsumerBuilder<'_> {
        ConsumerBuilder::new(name).ack_policy(AckPolicy::Explicit)
    }

    fn forgetful() -> ConsumerBuilder<'static> {
        ConsumerBuilder::new(b"c").ack_policy(AckPolicy::None)
    }

    #[test]
    fn what_makes_no_sense_is_refused() {
        let from_a_seq = acking(b"c").deliver_policy(DeliverPolicy::ByStartSeq);
        let mistakes = [
            (ConsumerBuilder::new(b"c"), "ack_policy"),
            (forgetful().max_inflight(10), "max_inflight"),
            (forgetful().max_subject_inflight(b"foo.>", 1), "max_subject_inflight"),
            (forgetful().ack_wait_ms(5_000), "ack_wait_ms"),
            (from_a_seq, "ByStartSeq"),
            (acking(b""), "queue group"),
        ];
        for (builder, word) in mistakes {
            match builder.request(7) {
                Err(ClientError::InvalidConfig(why)) => assert!(why.contains(word), "{why}"),
                other => panic!("{word}: {other:?}"),
            }
        }
    }

    #[test]
    fn every_setting_is_in_the_request() {
        let full = acking(b"c")
            .group(b"g")
            .filter(b"orders.>")
            .max_inflight(10_000)
            .max_subject_inflight(b"orders.basic.>", 1)
            .max_subject_inflight(b"orders.premium.>", 2)
            .ack_wait_ms(30_000)
            .deliver_policy(DeliverPolicy::ByStartSeq)
            .start_seq(5)
            .deliver_mode(DeliverMode::Fanout);
        let r = full.request(7).unwrap();
        assert_eq!((r.stream_id, r.name, r.group), (7, b"c".to_vec(), b"g".to_vec()));
        assert_eq!((r.subject, r.max_inflight), (b"orders.>".to_vec(), 10_000));
        assert_eq!((r.ack_policy, r.ack_wait_ms), (AckPolicy::Explicit as u8, 30_000));
        assert_eq!((r.deliver_policy, r.start_seq), (DeliverPolicy::ByStartSeq as u8, 5));
        assert_eq!(r.deliver_mode, DeliverMode::Fanout as u8);
        let limits: Vec<_> = r.subject_limits.iter().map(|l| l.limit).collect();
        assert_eq!(limits, [1, 2]);
        assert!(forgetful().request(7).is_ok());
    }

    /// The broker assumes neither, so the defaults have to be on the wire.
    #[test]
    fn the_defaults_are_those_of_every_client() {
        let named = acking(b"orders_worker").request(7).unwrap();
        assert_eq!(named.deliver_mode, DeliverMode::Queue as u8);
        assert_eq!(named.group, b"orders_worker");
        // In whatever order they are called.
        let grouped = acking(b"orders_worker").group(b"workers").stream_name(b"orders");
        assert_eq!(grouped.request(7).unwrap().group, b"workers");
        let nameless = acking(b"").stream_name(b"orders").request(7).unwrap();
        assert_eq!(nameless.group, b"orders");
    }

    /// `0` was no limit up to 0.8.0, so a broker may never see one.
    #[test]
    fn a_consumer_with_acks_always_asks_for_a_window() {
        let window = |c: ConsumerBuilder<'_>| c.request(7).unwrap().max_inflight;
        assert_eq!(window(acking(b"c")), 1000);
        assert_eq!(window(acking(b"c").max_inflight(0)), 1000);
        assert_eq!(window(acking(b"c").max_inflight(1)), 1);
        assert_eq!(window(forgetful()), 0);
    }
}
