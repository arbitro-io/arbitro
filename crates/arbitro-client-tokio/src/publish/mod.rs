//! Publish helpers — fire-and-forget and request/reply variants.
//!
//! Every awaiting variant encodes and reserves its reply before the `async`
//! block, so the returned future is `Send` and borrows nothing.

use std::future::Future;
use std::sync::atomic::Ordering;
use std::sync::Arc;

use arbitro_proto::v2::header::{entry_flag, HEADER_SIZE, MAX_FRAME_BODY_BYTES};
use arbitro_proto::v2::ingress::pub_frame::PubFrame;
use arbitro_proto::wire::msg_headers::{encode_extended_payload_vec, HDR_MSG_ID};
use bytes::Bytes;

use crate::error::{ClientError, RequestResult};
use crate::state::pending::ReplySlot;
use crate::state::Inner;
use crate::transport::encode::{
    encode_pub_batch_v2, encode_pub_delayed_v2, encode_pub_with_reply_v2, fits_u16, BatchEntry,
};
use crate::transport::frame::{WriteFrame, INLINE_CAP};
use arbitro_kit::route::AcquireError;
use arbitro_kit::stream::TrySendError;

/// Maximum number of entries in a single publish-batch frame.
/// Batches larger than this are automatically chunked by the client.
pub const PUBLISH_BATCH_MAX: usize = 256;

/// Default for [`ClientConfig::max_block`](crate::ClientConfig::max_block).
/// Same role as Kafka's `max.block.ms`: bounded so a genuinely dead peer
/// surfaces as an error instead of an unbounded hang.
pub const DEFAULT_MAX_BLOCK: std::time::Duration = std::time::Duration::from_secs(5);

/// A frame over the protocol's ceiling is refused here: on the wire it would
/// cost the whole connection, not just this publish.
#[inline]
fn fits_frame(frame: &WriteFrame) -> Result<(), ClientError> {
    let len = frame.as_slice().len();
    if len <= HEADER_SIZE + MAX_FRAME_BODY_BYTES {
        return Ok(());
    }
    Err(ClientError::InvalidConfig(format!(
        "the message takes {len} bytes, a frame carries at most {MAX_FRAME_BODY_BYTES}"
    )))
}

/// Lease a producer slot and `try_send` a single frame.
///
/// A full ring is [`ClientError::QueueFull`]: transient, and the caller may
/// retry or park. Reporting it as `ChannelClosed` is what silently dropped
/// tail batches — callers cannot tell "wait a moment" from "give up".
#[inline]
pub(crate) fn enqueue(inner: &Inner, frame: WriteFrame) -> Result<(), ClientError> {
    let mut lease = inner.pool.acquire().map_err(|e| match e {
        // Terminal: the channel is shut down and no lease will ever work.
        AcquireError::Closed => ClientError::ChannelClosed,
        // Transient: every ring is leased right now. Retryable.
        AcquireError::Exhausted => ClientError::PoolExhausted,
    })?;
    match lease.try_send(frame) {
        Ok(()) => Ok(()),
        Err(TrySendError::Full(_)) => Err(ClientError::QueueFull),
        Err(TrySendError::Closed(_)) => Err(ClientError::ChannelClosed),
    }
}

/// Enqueue, parking on the producer's backpressure waiter while the ring is
/// full (0% CPU — no polling). For callers that already await a broker
/// reply, so blocking here costs nothing they had not already accepted.
async fn enqueue_wait(inner: &Inner, frame: WriteFrame) -> Result<(), ClientError> {
    let mut lease = match inner.pool.acquire() {
        Ok(lease) => lease,
        Err(AcquireError::Closed) => return Err(ClientError::ChannelClosed),
        // More callers at once than rings. The outbound queue takes the frame:
        // each caller waits for its reply, so it holds one at most.
        Err(AcquireError::Exhausted) => return inner.send_control(frame.into_bytes()),
    };
    let frame = match lease.try_send(frame) {
        Ok(()) => return Ok(()),
        Err(TrySendError::Closed(_)) => return Err(ClientError::ChannelClosed),
        Err(TrySendError::Full(f)) => f,
    };
    match tokio::time::timeout(inner.cfg.max_block, lease.send_async(frame)).await {
        Ok(Ok(())) => Ok(()),
        // The value comes back only when the channel closed under us.
        Ok(Err(_)) => Err(ClientError::ChannelClosed),
        Err(_) => Err(ClientError::QueueFull),
    }
}

/// Count a publish as sent or failed.
#[inline]
fn counted<T>(inner: &Inner, r: Result<T, ClientError>) -> Result<T, ClientError> {
    let counter = match r {
        Ok(_) => &inner.metrics.publishes_sent,
        Err(_) => &inner.metrics.publish_errors,
    };
    counter.fetch_add(1, Ordering::Relaxed);
    r
}

/// Send an encoded publish and await the broker's reply to `seq`.
fn send_and_wait(
    inner: &Arc<Inner>,
    seq: u64,
    frame: Result<WriteFrame, ClientError>,
) -> impl Future<Output = RequestResult> + Send {
    let ready = frame.and_then(|f| Ok((inner.expect_reply(seq)?, f)));
    let inner = Arc::clone(inner);
    async move {
        let sent: RequestResult = async {
            let (slot, frame) = ready?;
            enqueue_wait(&inner, frame).await?;
            slot.wait(inner.cfg.request_timeout).await
        }
        .await;
        counted(&inner, sent)
    }
}

/// Encode a single PubFrame into a `WriteFrame`.
///
/// Frames ≤ `INLINE_CAP` bytes are stored inline (zero heap allocation).
/// Larger frames fall back to a `Bytes` allocation.
///
/// Pass `msg_id = &[]` for the legacy / non-dedup case. A non-empty
/// `msg_id` opts the message into broker-side idempotency dedup on
/// streams that have a non-zero `idempotency_window_ms`.
#[inline]
pub(crate) fn encode_pub_frame(
    seq: u64,
    stream_id: u32,
    entry_flags: u8,
    subject: &[u8],
    msg_id: &[u8],
    payload: &[u8],
) -> Result<WriteFrame, ClientError> {
    fits_u16("subject", subject)?;
    fits_u16("msg_id", msg_id)?;
    let size = PubFrame::wire_size(subject.len(), msg_id.len(), payload.len());
    let encode = |buf: &mut [u8]| {
        PubFrame::encode_into(buf, seq, stream_id, 0, entry_flags, subject, msg_id, payload);
    };
    if size <= INLINE_CAP {
        let mut data = [0u8; INLINE_CAP];
        encode(&mut data[..size]);
        return Ok(WriteFrame::Inline(data, size as u16));
    }
    let mut buf = vec![0u8; size];
    encode(&mut buf);
    let frame = WriteFrame::Mono(Bytes::from(buf));
    fits_frame(&frame).map(|()| frame)
}

fn encode_batch(
    seq: u64,
    stream_id: u32,
    entries: &[BatchEntry<'_>],
) -> Result<WriteFrame, ClientError> {
    for e in entries {
        fits_u16("subject", e.subject)?;
        fits_u16("msg_id", e.msg_id)?;
    }
    let frame = WriteFrame::PubBatch(encode_pub_batch_v2(seq, stream_id, 0, entries));
    fits_frame(&frame).map(|()| frame)
}

/// Fire-and-forget publish (single subject, single payload).
#[inline]
pub(crate) fn publish(
    inner: &Inner,
    stream_id: u32,
    subject: &[u8],
    msg_id: &[u8],
    payload: &[u8],
) -> Result<(), ClientError> {
    let seq = inner.seq_alloc.next();
    let sent = encode_pub_frame(seq, stream_id, 0, subject, msg_id, payload)
        .and_then(|frame| enqueue(inner, frame));
    counted(inner, sent)
}

/// [`publish`] for a caller that can wait: a full ring parks it instead of
/// refusing the message.
pub(crate) async fn publish_parked(
    inner: &Inner,
    stream_id: u32,
    subject: &[u8],
    payload: &[u8],
) -> Result<(), ClientError> {
    let seq = inner.seq_alloc.next();
    let sent = match encode_pub_frame(seq, stream_id, 0, subject, &[], payload) {
        Ok(frame) => enqueue_wait(inner, frame).await,
        Err(e) => Err(e),
    };
    counted(inner, sent)
}

/// Fire-and-forget batch publish.
///
/// Automatically chunks into sub-batches of [`PUBLISH_BATCH_MAX`] entries
/// when the caller provides more than 256 entries. Every chunk is encoded
/// before the first one leaves: a bad entry refuses the whole batch.
pub(crate) fn publish_batch(
    inner: &Inner,
    stream_id: u32,
    entries: &[BatchEntry<'_>],
) -> Result<(), ClientError> {
    let send = || {
        let frames = entries
            .chunks(PUBLISH_BATCH_MAX)
            .map(|chunk| encode_batch(inner.seq_alloc.next(), stream_id, chunk))
            .collect::<Result<Vec<_>, _>>()?;
        frames.into_iter().try_for_each(|f| enqueue(inner, f))
    };
    counted_batch(inner, entries.len(), send())
}

fn counted_batch<T>(
    inner: &Inner,
    entries: usize,
    r: Result<T, ClientError>,
) -> Result<T, ClientError> {
    match r {
        Ok(_) => &inner.metrics.publish_batch_entries,
        Err(_) => &inner.metrics.publish_errors,
    }
    .fetch_add(entries as u64, Ordering::Relaxed);
    r
}

/// Publish and await the broker's reply.
pub(crate) fn publish_wait(
    inner: &Arc<Inner>,
    stream_id: u32,
    subject: &[u8],
    msg_id: &[u8],
    payload: Bytes,
) -> impl Future<Output = RequestResult> + Send {
    let seq = inner.seq_alloc.next();
    let frame = encode_pub_frame(seq, stream_id, 0, subject, msg_id, &payload);
    send_and_wait(inner, seq, frame)
}

/// Delayed publish — parks the message in the broker's delayed journal.
/// The message will be delivered to consumers after `delay_ms` milliseconds.
/// Returns a future that resolves once the broker confirms receipt.
pub(crate) fn publish_delayed(
    inner: &Arc<Inner>,
    stream_id: u32,
    subject: &[u8],
    msg_id: &[u8],
    payload: Bytes,
    delay_ms: u64,
) -> impl Future<Output = RequestResult> + Send {
    let seq = inner.seq_alloc.next();
    let encode = || {
        fits_u16("subject", subject)?;
        fits_u16("msg_id", msg_id)?;
        let body = encode_pub_delayed_v2(seq, stream_id, subject, msg_id, &payload, delay_ms);
        let frame = WriteFrame::Mono(body);
        fits_frame(&frame).map(|()| frame)
    };
    send_and_wait(inner, seq, encode())
}

/// Publish with a reply-to subject (request/reply pattern).
///
/// The broker stores the entry with the reply_to subject and delivers it
/// to consumers. Consumers see `msg.reply_to()` and can publish a response
/// to that subject. The caller is responsible for subscribing to the
/// reply_to subject (typically an `_INBOX.<token>` pattern) before calling.
pub(crate) fn publish_with_reply(
    inner: &Arc<Inner>,
    stream_id: u32,
    subject: &[u8],
    reply_to: &[u8],
    msg_id: &[u8],
    payload: Bytes,
) -> impl Future<Output = RequestResult> + Send {
    let seq = inner.seq_alloc.next();
    let encode = || {
        fits_u16("subject", subject)?;
        fits_u16("reply_to", reply_to)?;
        fits_u16("msg_id", msg_id)?;
        let body = encode_pub_with_reply_v2(seq, stream_id, subject, reply_to, msg_id, &payload);
        let frame = WriteFrame::Mono(body);
        fits_frame(&frame).map(|()| frame)
    };
    send_and_wait(inner, seq, encode())
}

/// Batch publish that awaits the broker's reply to EVERY chunk of
/// [`PUBLISH_BATCH_MAX`] entries: an `Ok` covers all of them.
///
/// Returns the reply of the **first** chunk (`first_seq`), or the first error.
/// After an error some of the entries may be stored already; `msg_id`s make a
/// retry of the whole batch safe.
pub(crate) fn publish_batch_wait(
    inner: &Arc<Inner>,
    stream_id: u32,
    entries: &[BatchEntry<'_>],
) -> impl Future<Output = RequestResult> + Send {
    let encode = |chunk: &[BatchEntry<'_>]| {
        let seq = inner.seq_alloc.next();
        let frame = encode_batch(seq, stream_id, chunk)?;
        Ok((inner.expect_reply(seq)?, frame))
    };
    // `chunks` yields nothing for an empty batch, and the broker has an
    // answer for that one too.
    let ready: Result<Vec<(ReplySlot, WriteFrame)>, ClientError> = match entries {
        [] => encode(entries).map(|one| vec![one]),
        _ => entries.chunks(PUBLISH_BATCH_MAX).map(encode).collect(),
    };
    let (inner, count) = (Arc::clone(inner), entries.len());

    async move {
        let sent: RequestResult = async {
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

/// Publish with arbitrary headers and await broker confirmation.
///
/// The payload travels as a pre-encoded ExtendedPayload (user payload +
/// headers TLV) with `entry_flags = HAS_HEADERS`, so the broker stores it
/// directly without re-wrapping. If `headers` contains an entry with key
/// `HDR_MSG_ID`, its value is also placed in the frame's dedicated `msg_id`
/// field for runtime idempotency.
pub(crate) fn publish_with_headers(
    inner: &Arc<Inner>,
    stream_id: u32,
    subject: &[u8],
    headers: &[(&[u8], &[u8])],
    payload: Bytes,
) -> impl Future<Output = RequestResult> + Send {
    let msg_id: &[u8] = headers
        .iter()
        .find(|(k, _)| *k == HDR_MSG_ID)
        .map(|(_, v)| *v)
        .unwrap_or(&[]);
    let extended = encode_extended_payload_vec(&payload, headers);
    let seq = inner.seq_alloc.next();
    let flags = entry_flag::HAS_HEADERS;
    let frame = encode_pub_frame(seq, stream_id, flags, subject, msg_id, &extended);
    send_and_wait(inner, seq, frame)
}
