//! The part of [`Client`] that publishes.
//!
//! * `frames` — what a publish looks like on the wire.
//! * `send` — how it leaves, and how its reply comes back.
//!
//! Every method that waits encodes before it returns its future, which borrows
//! nothing from the caller.

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use arbitro_proto::v2::header::entry_flag;
use arbitro_proto::wire::msg_headers::{encode_extended_payload_vec, HDR_MSG_ID};
use bytes::Bytes;

use crate::client::Client;
use crate::error::{ClientError, RequestResult};

mod frames;
mod send;

pub use frames::BatchEntry;
pub(crate) use send::publish_parked;
use send::{confirmed, counted, counted_batch, enqueue, enqueue_wait, reserve};

/// How many messages a batch frame carries. A longer batch travels as several.
pub const PUBLISH_BATCH_MAX: usize = 256;

/// Default for [`ClientConfig::max_block`](crate::ClientConfig::max_block).
pub const DEFAULT_MAX_BLOCK: Duration = Duration::from_secs(5);

// ── Without waiting for the broker ───────────────────────────────────────────

impl Client {
    /// Publish without waiting for the broker. When the outgoing queue is full
    /// this is [`ClientError::QueueFull`]: nothing was sent, try again.
    #[inline]
    pub fn publish(
        &self,
        stream_id: u32,
        subject: &[u8],
        payload: Bytes,
    ) -> Result<(), ClientError> {
        self.publish_now(stream_id, subject, &[], &payload)
    }

    /// [`Client::publish`] with a `msg_id`: on a stream with an idempotency
    /// window the broker stores a message with the same id once.
    #[inline]
    pub fn publish_with_id(
        &self,
        stream_id: u32,
        subject: &[u8],
        msg_id: &[u8],
        payload: Bytes,
    ) -> Result<(), ClientError> {
        self.publish_now(stream_id, subject, msg_id, &payload)
    }

    /// [`Client::publish`] for a payload that is only borrowed.
    #[inline]
    pub fn publish_bytes(
        &self,
        stream_id: u32,
        subject: &[u8],
        payload: &[u8],
    ) -> Result<(), ClientError> {
        self.publish_now(stream_id, subject, &[], payload)
    }

    #[inline]
    fn publish_now(
        &self,
        stream_id: u32,
        subject: &[u8],
        msg_id: &[u8],
        payload: &[u8],
    ) -> Result<(), ClientError> {
        let seq = self.inner.seq_alloc.next();
        let sent = frames::single(seq, stream_id, 0, subject, msg_id, payload)
            .and_then(|frame| enqueue(&self.inner, frame));
        counted(&self.inner, sent)
    }

    /// [`Client::publish`] for many messages. More than [`PUBLISH_BATCH_MAX`]
    /// travel as several frames, so an error can leave the first ones sent.
    pub fn publish_batch(
        &self,
        stream_id: u32,
        entries: &[BatchEntry<'_>],
    ) -> Result<(), ClientError> {
        let inner = &self.inner;
        let send = || {
            // All of them before the first leaves: a bad entry refuses the
            // whole batch.
            let frames = entries
                .chunks(PUBLISH_BATCH_MAX)
                .map(|chunk| frames::batch(inner.seq_alloc.next(), stream_id, chunk))
                .collect::<Result<Vec<_>, _>>()?;
            frames.into_iter().try_for_each(|f| enqueue(inner, f))
        };
        counted_batch(inner, entries.len(), send())
    }
}

// ── Until the broker has it ──────────────────────────────────────────────────

impl Client {
    /// Publish and wait until the broker has the message. The number in the
    /// reply is its seq.
    ///
    /// Whether it is on disk by then is up to the broker's fsync policy.
    #[inline]
    pub fn publish_wait(
        &self,
        stream_id: u32,
        subject: &[u8],
        payload: Bytes,
    ) -> impl Future<Output = RequestResult> + Send {
        self.publish_wait_with_id(stream_id, subject, &[], payload)
    }

    /// [`Client::publish_wait`] with a `msg_id`. One that the stream saw
    /// within its idempotency window is refused with `IdempotencyDuplicate`.
    #[inline]
    pub fn publish_wait_with_id(
        &self,
        stream_id: u32,
        subject: &[u8],
        msg_id: &[u8],
        payload: Bytes,
    ) -> impl Future<Output = RequestResult> + Send {
        let ready = reserve(&self.inner, |seq| {
            frames::single(seq, stream_id, 0, subject, msg_id, &payload)
        });
        confirmed(&self.inner, ready)
    }

    /// [`Client::publish_wait`] for many messages. The reply is the one to the
    /// first frame, with the seq of the first message.
    ///
    /// It covers every message, however many frames they took. After an error
    /// some may be stored: give them a `msg_id` to retry safely.
    pub fn publish_batch_wait(
        &self,
        stream_id: u32,
        entries: &[BatchEntry<'_>],
    ) -> impl Future<Output = RequestResult> + Send {
        let batch = |chunk: &[BatchEntry<'_>]| {
            reserve(&self.inner, |seq| frames::batch(seq, stream_id, chunk))
        };
        // `chunks` yields nothing for an empty batch, and the broker has an
        // answer for that one too.
        let ready: Result<Vec<_>, ClientError> = match entries {
            [] => batch(entries).map(|one| vec![one]),
            _ => entries.chunks(PUBLISH_BATCH_MAX).map(batch).collect(),
        };
        let (inner, count) = (Arc::clone(&self.inner), entries.len());
        async move {
            let sent = async {
                let mut slots = Vec::new();
                for (slot, frame) in ready? {
                    enqueue_wait(&inner, frame).await?;
                    slots.push(slot);
                }
                let mut first = None;
                for slot in slots {
                    let reply = slot.wait(inner.cfg.request_timeout).await?;
                    first.get_or_insert(reply);
                }
                first.ok_or(ClientError::ChannelClosed)
            }
            .await;
            counted_batch(&inner, count, sent)
        }
    }

    /// Publish a message that is delivered after `delay_ms`, at most 7 days,
    /// and wait until the broker has it. The number in the reply is `0`: it
    /// gets its seq when it is due.
    pub fn publish_delayed(
        &self,
        stream_id: u32,
        subject: &[u8],
        payload: Bytes,
        delay_ms: u64,
    ) -> impl Future<Output = RequestResult> + Send {
        self.publish_delayed_with_id(stream_id, subject, &[], payload, delay_ms)
    }

    /// [`Client::publish_delayed`] with a `msg_id`. It counts as seen from
    /// now, not from when the message is due.
    pub fn publish_delayed_with_id(
        &self,
        stream_id: u32,
        subject: &[u8],
        msg_id: &[u8],
        payload: Bytes,
        delay_ms: u64,
    ) -> impl Future<Output = RequestResult> + Send {
        let ready = reserve(&self.inner, |seq| {
            frames::delayed(seq, stream_id, subject, msg_id, &payload, delay_ms)
        });
        confirmed(&self.inner, ready)
    }

    /// Publish a message that says where to answer, and wait until the broker
    /// has it. [`Client::service`] does all of this for you.
    ///
    /// Subscribe to `reply_to` before.
    pub fn publish_with_reply(
        &self,
        stream_id: u32,
        subject: &[u8],
        reply_to: &[u8],
        payload: Bytes,
    ) -> impl Future<Output = RequestResult> + Send {
        self.publish_with_reply_msg_id(stream_id, subject, reply_to, &[], payload)
    }

    /// [`Client::publish_with_reply`] with a `msg_id`. One that the stream saw
    /// within its idempotency window is refused with `IdempotencyDuplicate`.
    pub fn publish_with_reply_msg_id(
        &self,
        stream_id: u32,
        subject: &[u8],
        reply_to: &[u8],
        msg_id: &[u8],
        payload: Bytes,
    ) -> impl Future<Output = RequestResult> + Send {
        let ready = reserve(&self.inner, |seq| {
            frames::with_reply(seq, stream_id, subject, reply_to, msg_id, &payload)
        });
        confirmed(&self.inner, ready)
    }

    /// Publish a message with headers, and wait until the broker has it. They
    /// are stored with it, and are not delivered.
    ///
    /// The value of a header `msg-id` is the message's `msg_id`.
    pub fn publish_with_headers(
        &self,
        stream_id: u32,
        subject: &[u8],
        headers: &[(&[u8], &[u8])],
        payload: Bytes,
    ) -> impl Future<Output = RequestResult> + Send {
        let id = headers.iter().find(|(key, _)| *key == HDR_MSG_ID);
        let msg_id = id.map_or(&[][..], |(_, value)| value);
        let extended = encode_extended_payload_vec(&payload, headers);
        let ready = reserve(&self.inner, |seq| {
            let flags = entry_flag::HAS_HEADERS;
            frames::single(seq, stream_id, flags, subject, msg_id, &extended)
        });
        confirmed(&self.inner, ready)
    }
}

// ── Old names ────────────────────────────────────────────────────────────────

impl Client {
    /// Deprecated alias for [`publish_wait`](Self::publish_wait).
    #[deprecated(note = "renamed to `publish_wait` — it waits for the broker OK, not a disk fsync")]
    #[inline]
    pub fn publish_sync(
        &self,
        stream_id: u32,
        subject: &[u8],
        payload: Bytes,
    ) -> impl Future<Output = RequestResult> + Send {
        self.publish_wait(stream_id, subject, payload)
    }

    /// Deprecated alias for [`publish_wait_with_id`](Self::publish_wait_with_id).
    #[deprecated(note = "renamed to `publish_wait_with_id`")]
    #[inline]
    pub fn publish_sync_with_id(
        &self,
        stream_id: u32,
        subject: &[u8],
        msg_id: &[u8],
        payload: Bytes,
    ) -> impl Future<Output = RequestResult> + Send {
        self.publish_wait_with_id(stream_id, subject, msg_id, payload)
    }

    /// Deprecated alias for [`publish_batch_wait`](Self::publish_batch_wait).
    #[deprecated(note = "renamed to `publish_batch_wait`")]
    #[inline]
    pub fn publish_batch_sync(
        &self,
        stream_id: u32,
        entries: &[BatchEntry<'_>],
    ) -> impl Future<Output = RequestResult> + Send {
        self.publish_batch_wait(stream_id, entries)
    }
}
