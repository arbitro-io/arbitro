//! Delivered message type and its acknowledgement / nack.

use std::sync::atomic::Ordering;
use std::sync::Arc;

use arbitro_proto::v2::ingress::pub_with_reply::decode_reply_to;
use bytes::Bytes;

use crate::error::ClientError;
use crate::manage::number_in;
use crate::state::Inner;
use crate::transport::encode::encode_asking_ack_v2;

/// Internal command enqueued by `Message::ack()` and drained by the sender
/// task.  Never exposed publicly.
pub(crate) struct AckCmd {
    pub seq: u64,
    pub consumer_id: u32,
    pub sub_id: u32,
}

/// Internal command enqueued by `Message::nack()` / `nack_delay()` and
/// drained by the sender task.
pub(crate) struct NackCmd {
    pub seq: u64,
    pub consumer_id: u32,
    pub sub_id: u32,
    pub delay_ms: u32,
}

/// A message delivered from a broker consumer subscription.
///
/// Subject, reply_to and payload are all zero-copy `Bytes` slices of the
/// original read-buffer frame. The subject used to be copied into a
/// `Box<[u8]>` — one allocation and one memcpy per delivery — on the
/// reasoning that borrowing would pin the whole batch frame. It pins it
/// either way: the payload is a slice of that same frame. So the copy
/// bought nothing, and under fanout it was paid once per sibling.
pub struct Message {
    pub seq: u64,
    pub consumer_id: u32,
    pub stream_id: u32,
    pub sub_id: u32,
    subject: Bytes,
    reply_to: Bytes,
    payload: Bytes,
    inner: Arc<Inner>,
    /// Durable dedup slot for this delivery's `(stream, consumer)`, resolved
    /// once at subscribe time. `None` when persistence is disabled. On ack the
    /// message's `seq` is recorded here so a redelivery after restart is
    /// recognized and skipped. See [`crate::ackstore`].
    slot: Option<Arc<dyn crate::ackstore::SlotRef>>,
}

impl std::fmt::Debug for Message {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Message")
            .field("seq", &self.seq)
            .field("consumer_id", &self.consumer_id)
            .field("stream_id", &self.stream_id)
            .field("payload_len", &self.payload.len())
            .finish()
    }
}

impl Message {
    /// Construct a new `Message`.  Called from the demux path only.
    #[inline]
    pub(crate) fn new(
        seq: u64,
        consumer_id: u32,
        stream_id: u32,
        sub_id: u32,
        subject: Bytes,
        reply_to: Bytes,
        payload: Bytes,
        inner: Arc<Inner>,
        slot: Option<Arc<dyn crate::ackstore::SlotRef>>,
    ) -> Self {
        Self {
            seq,
            consumer_id,
            stream_id,
            sub_id,
            subject,
            reply_to,
            payload,
            inner,
            slot,
        }
    }

    /// What this message costs while it waits in a queue.
    #[inline]
    pub(crate) fn held_bytes(&self) -> usize {
        size_of::<Self>() + self.subject.len() + self.reply_to.len() + self.payload.len()
    }

    /// Borrow the subject bytes.
    #[inline]
    pub fn subject(&self) -> &[u8] {
        &self.subject
    }

    /// Reply-to address bytes (raw, including stream_id prefix if encoded).
    #[inline]
    pub fn reply_to_raw(&self) -> &[u8] {
        &self.reply_to
    }

    /// Returns `true` if this message has a reply_to address.
    #[inline]
    pub fn has_reply_to(&self) -> bool {
        !self.reply_to.is_empty()
    }

    /// Clone the payload `Bytes` handle (zero-copy — bumps an Arc ref-count).
    #[inline]
    pub fn payload(&self) -> Bytes {
        self.payload.clone()
    }

    /// Borrow the payload bytes without cloning the Bytes handle.
    #[inline]
    pub fn data(&self) -> &[u8] {
        &self.payload
    }

    /// Reply to the sender of this message.
    ///
    /// Crate-internal on purpose: this is the transport the service
    /// dispatcher uses to deliver a handler's return value, not a method
    /// callers are meant to reach for. A `reply_to` address is only ever
    /// attached by `Service::request`, so on any other delivery this can
    /// do nothing but fail — exposing it publicly only invites writing
    /// request/reply by hand, outside the framework that manages the
    /// matching ack/nack. Handlers answer by returning bytes; see
    /// [`crate::service::HandlerResult`].
    ///
    /// Returns `ClientError::NoReplyAddress` if reply_to is empty or not
    /// in the encoded (0xFF stream_id prefix) format.
    ///
    /// Waits for room in the outgoing ring, not for the broker's
    /// confirmation.
    pub(crate) async fn reply(&self, payload: &[u8]) -> Result<(), ClientError> {
        let (stream_id, subject) =
            decode_reply_to(&self.reply_to).ok_or(ClientError::NoReplyAddress)?;
        crate::publish::publish_parked(&self.inner, stream_id, subject, payload).await
    }

    /// Fire-and-forget acknowledgement.
    ///
    /// Queued, and sent in the order of the calls: dropping the subscription
    /// or calling [`Client::close`](crate::Client::close) right after it does
    /// not undo it. After `close` it does nothing, and the broker delivers the
    /// message again.
    #[inline]
    pub fn ack(&self) {
        self.record();
        self.inner.ack(AckCmd {
            seq: self.seq,
            consumer_id: self.consumer_id,
            sub_id: self.sub_id,
        });
    }

    /// An [`ack`](Self::ack) that waits until the broker has it.
    ///
    /// `Ok(false)`: the broker did not wait for this ack. The message was
    /// acked before, or is to be delivered again. An error, and it is not
    /// known: the ack can be repeated.
    ///
    /// Every call is a round-trip, so one after the other is much slower than
    /// `ack`. The broker writes the progress of a consumer down within half a
    /// second: one that crashes before that may still deliver the message
    /// again. A broker older than this method does not answer, and the call
    /// times out.
    pub async fn ack_sync(&self) -> Result<bool, ClientError> {
        self.record();
        let seq = self.inner.seq_alloc.next();
        let frame = encode_asking_ack_v2(seq, self.consumer_id, self.seq, self.sub_id);
        Ok(number_in(&self.inner.request(seq, frame).await?)? > 0)
    }

    /// Durable dedup: record this seq as processed so a redelivery (even after
    /// a client restart) is recognized and skipped. Append is buffered — a
    /// periodic `Store::sync` makes it durable. Idempotent.
    #[inline]
    fn record(&self) {
        let Some(slot) = &self.slot else { return };
        let metrics = &self.inner.metrics;
        match slot.record(self.seq) {
            Ok(()) => {
                metrics.ackstore_records.fetch_add(1, Ordering::Relaxed);
            }
            Err(e) => {
                metrics.ackstore_errors.fetch_add(1, Ordering::Relaxed);
                tracing::warn!(seq = self.seq, error = %e, "ackstore: record failed");
            }
        }
    }

    /// Fire-and-forget negative acknowledgement (immediate requeue).
    ///
    /// Queued like an [`ack`](Self::ack): the broker will requeue the message
    /// for redelivery to this consumer. After
    /// [`Client::close`](crate::Client::close) it does nothing, and the broker
    /// requeues what the connection held.
    #[inline]
    pub fn nack(&self) {
        self.nack_delay(0);
    }

    /// Negative acknowledgement with delayed redelivery.
    ///
    /// The message comes again when `delay_ms` milliseconds have passed.
    #[inline]
    pub fn nack_delay(&self, delay_ms: u32) {
        self.inner.nack(NackCmd {
            seq: self.seq,
            consumer_id: self.consumer_id,
            sub_id: self.sub_id,
            delay_ms,
        });
    }
}
