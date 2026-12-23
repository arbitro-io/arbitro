//! How the frame of a publish leaves, and how its reply comes back.

use std::future::Future;
use std::sync::atomic::Ordering;
use std::sync::Arc;

use arbitro_kit::route::AcquireError;
use arbitro_kit::stream::TrySendError;

use super::frames;
use crate::error::{ClientError, RequestResult};
use crate::state::pending::ReplySlot;
use crate::state::Inner;
use crate::transport::frame::WriteFrame;

/// Put a frame in a ring, or say at once why not.
#[inline]
pub(super) fn enqueue(inner: &Inner, frame: WriteFrame) -> Result<(), ClientError> {
    let mut lease = inner.pool.acquire().map_err(|e| match e {
        AcquireError::Closed => ClientError::ChannelClosed,
        // Every ring is leased right now.
        AcquireError::Exhausted => ClientError::PoolExhausted,
    })?;
    match lease.try_send(frame) {
        Ok(()) => Ok(()),
        Err(TrySendError::Full(_)) => Err(ClientError::QueueFull),
        Err(TrySendError::Closed(_)) => Err(ClientError::ChannelClosed),
    }
}

/// [`enqueue`] for a caller that can wait for room in a full ring.
pub(super) async fn enqueue_wait(inner: &Inner, frame: WriteFrame) -> Result<(), ClientError> {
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
pub(super) fn counted<T>(inner: &Inner, r: Result<T, ClientError>) -> Result<T, ClientError> {
    let counter = match r {
        Ok(_) => &inner.metrics.publishes_sent,
        Err(_) => &inner.metrics.publish_errors,
    };
    counter.fetch_add(1, Ordering::Relaxed);
    r
}

pub(super) fn counted_batch<T>(
    inner: &Inner,
    entries: usize,
    r: Result<T, ClientError>,
) -> Result<T, ClientError> {
    let counter = match r {
        Ok(_) => &inner.metrics.publish_batch_entries,
        Err(_) => &inner.metrics.publish_errors,
    };
    counter.fetch_add(entries as u64, Ordering::Relaxed);
    r
}

/// A frame, and the place where the reply to it will come in.
pub(super) type Ready = Result<(ReplySlot, WriteFrame), ClientError>;

pub(super) fn reserve(
    inner: &Inner,
    encode: impl FnOnce(u64) -> Result<WriteFrame, ClientError>,
) -> Ready {
    let seq = inner.seq_alloc.next();
    let frame = encode(seq)?;
    Ok((inner.expect_reply(seq)?, frame))
}

/// Send the frame, and await the reply to it.
pub(super) fn confirmed(
    inner: &Arc<Inner>,
    ready: Ready,
) -> impl Future<Output = RequestResult> + Send {
    let inner = Arc::clone(inner);
    async move {
        let sent = async {
            let (slot, frame) = ready?;
            enqueue_wait(&inner, frame).await?;
            slot.wait(inner.cfg.request_timeout).await
        }
        .await;
        counted(&inner, sent)
    }
}

/// Publish without waiting for the broker, but for room.
pub(crate) async fn publish_parked(
    inner: &Inner,
    stream_id: u32,
    subject: &[u8],
    payload: &[u8],
) -> Result<(), ClientError> {
    let seq = inner.seq_alloc.next();
    let sent = match frames::single(seq, stream_id, 0, subject, &[], payload) {
        Ok(frame) => enqueue_wait(inner, frame).await,
        Err(e) => Err(e),
    };
    counted(inner, sent)
}
