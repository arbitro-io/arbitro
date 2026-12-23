//! Per-session lifecycle: dial, handshake, replay subscriptions, run writer
//! and reader until either ends, redial — and the one way out for good.

use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::{Bytes, BytesMut};
use tokio::io::{AsyncWrite, AsyncWriteExt};
use tokio_util::sync::CancellationToken;
use tracing::{debug, warn};

use arbitro_proto::v2::ingress::hello::Role;

use crate::conn::dial::{dial, ReadHalf, WriteHalf};
use crate::conn::reconnect::Backoff;
use crate::error::ClientError;
use crate::state::Inner;
use crate::transport::encode::{encode_ack_state_req_v2, encode_auth_v2, encode_hello_v2};
use crate::transport::frame::WriteConsumer;
use crate::transport::reader::reader_task;
use crate::transport::writer::{disconnect_frame, writer_task};

/// How long a closing client goes on sending what was already queued.
const CLOSE_FLUSH: Duration = Duration::from_secs(1);
/// A session shorter than this did not work: the broker accepted and hung up.
/// The backoff then goes on growing instead of starting over.
const STABLE_AFTER: Duration = Duration::from_secs(1);

/// Spawn the background connection loop.
///
/// Establishes the first TCP connection + handshake before returning so
/// callers get a fast failure on bad addresses.  All subsequent reconnects
/// happen silently in the background task.
pub(crate) async fn spawn_connection(
    consumer: WriteConsumer,
    inner: Arc<Inner>,
) -> Result<(), ClientError> {
    let link = connect(&inner).await?;
    tokio::spawn(supervise(consumer, link, inner));
    Ok(())
}

async fn connect(inner: &Inner) -> Result<(ReadHalf, WriteHalf), ClientError> {
    let (r, mut w) = dial(&inner.cfg).await?;
    write_handshake(&mut w, inner.cfg.auth_token.as_deref()).await?;
    Ok((r, w))
}

/// Whichever way the supervisor ends, a panic included, nobody is left
/// waiting on a connection that will not come back.
struct EndClient(Arc<Inner>);

impl Drop for EndClient {
    fn drop(&mut self) {
        self.0.shut_down();
        self.0.ended.cancel();
    }
}

async fn supervise(
    mut consumer: WriteConsumer,
    mut link: (ReadHalf, WriteHalf),
    inner: Arc<Inner>,
) {
    let _end = EndClient(Arc::clone(&inner));
    let mut back = Backoff::new(&inner.cfg.reconnect);

    loop {
        let session = inner.cancel.child_token();
        *inner.session_cancel.lock().unwrap() = Some(session.clone());
        let started = Instant::now();
        let res = run_session(&mut consumer, link, &inner, session).await;
        *inner.session_cancel.lock().unwrap() = None;
        inner.pending.drain_disconnected();

        if inner.cancel.is_cancelled() {
            match res {
                Ok(()) => debug!("connection closed"),
                Err(e) => {
                    warn!(error = %e, "closed before the broker had read everything");
                    warn_discarded(&mut consumer);
                }
            }
            return;
        }
        warn!(error = ?res, "session ended, will reconnect");

        if started.elapsed() >= STABLE_AFTER {
            back.reset();
        }
        let Some(next) = redial(&inner, &mut back).await else {
            warn_discarded(&mut consumer);
            return;
        };
        link = next;
        inner.metrics.reconnects.fetch_add(1, Ordering::Relaxed);
    }
}

/// Keep trying until there is a connection. `None` when the client was closed
/// or ran out of attempts.
async fn redial(inner: &Inner, back: &mut Backoff) -> Option<(ReadHalf, WriteHalf)> {
    while let Some(delay) = back.next() {
        let attempt = async {
            tokio::time::sleep(delay).await;
            connect(inner).await
        };
        tokio::select! {
            _ = inner.cancel.cancelled() => return None,
            r = attempt => match r {
                Ok(link) => return Some(link),
                Err(e) => warn!(?e, "reconnect failed"),
            }
        }
    }
    warn!(attempts = back.attempts(), "reconnect attempts exhausted, giving up");
    None
}

/// Say what is being thrown away: fire-and-forget publishes got an `Ok` for
/// reaching the ring, and there is no connection left to send them on.
fn warn_discarded(consumer: &mut WriteConsumer) {
    let mut frames = 0u64;
    while consumer.try_recv().is_some() {
        frames += 1;
    }
    if frames > 0 {
        warn!(frames, "client ended while disconnected; queued frames discarded");
    }
}

/// Write the v2 handshake: Hello, then the Auth frame when a token is set.
///
/// This is the **only** place either frame is written, and it runs on the
/// first dial *and* on every redial — so a reconnect cannot silently drop
/// authentication. That single choke point is the whole reason the token is
/// not sent from `connect()`.
///
/// Both frames go out in one `write_all`. The broker's handshake deadline
/// covers Hello + Auth together, and pipelining them means the client never
/// waits in between.
///
/// Nothing is awaited here: the broker answers only on *failure* (an error
/// frame, then close). Success is silent, so waiting for a reply would hang
/// forever. The reader classifies `AuthRequired`/`AuthFailed` and shuts the
/// session down.
async fn write_handshake<W: AsyncWrite + Unpin + ?Sized>(
    w: &mut W,
    auth_token: Option<&str>,
) -> Result<(), ClientError> {
    let hello = encode_hello_v2(Role::Client);
    match auth_token {
        None => w.write_all(&hello).await?,
        Some(token) => {
            let auth = encode_auth_v2(token.as_bytes());
            let mut buf = Vec::with_capacity(hello.len() + auth.len());
            buf.extend_from_slice(&hello);
            buf.extend_from_slice(&auth);
            w.write_all(&buf).await?;
        }
    }
    Ok(())
}

/// Everything the broker forgot with the old connection: the subscriptions,
/// the cursor requests and the crons.
fn replay_frames(inner: &Inner) -> Vec<Bytes> {
    let mut frames = inner
        .subscriptions
        .replay_frames(|seq| inner.pending.awaits(seq));
    frames.extend(ack_state_reqs(inner));
    frames.extend(crate::cron::replay_frames(inner));
    frames
}

/// Ack-reliability: request the broker's cursor/retention state for every
/// consumer with outstanding deferred acks, AND for every consumer that
/// carries a durable ackstore slot. The `AckStateRep` handler in
/// `ackrel::broker` drives the follow-up `AckBatchFrame` flush and the WAL
/// `confirm_up_to` purge.
///
/// The slotted sweep exists for the reconnect-purge guarantee: WAL entries
/// recorded by a session that died before its `AckBatchResp` arrived are
/// never confirmed by the normal flow, so on every (re)connect each slotted
/// consumer asks the broker for its authoritative cursor once and drops
/// everything at or below it. Cold path — one 24 B frame per consumer per
/// (re)connect, nothing added to the delivery/ack hot path.
fn ack_state_reqs(inner: &Inner) -> Vec<Bytes> {
    let mut consumers = inner.ackrel.active_consumers();
    // Durable-dedup consumers with no outstanding deferred acks still need
    // the cursor snapshot (idle consumers never see an AckBatchResp).
    for consumer_id in inner.subscriptions.dedup_consumers() {
        if !consumers.iter().any(|&(id, _)| id == consumer_id) {
            consumers.push((consumer_id, inner.ackrel.generation_of(consumer_id)));
        }
    }
    consumers
        .into_iter()
        .map(|(id, generation)| encode_ack_state_req_v2(inner.seq_alloc.next(), id, generation))
        .collect()
}

/// Run writer + reader concurrently until the first of the two ends, or the
/// client closes and its queues are flushed.
async fn run_session(
    consumer: &mut WriteConsumer,
    (r, mut w): (ReadHalf, WriteHalf),
    inner: &Arc<Inner>,
    session: CancellationToken,
) -> Result<(), ClientError> {
    // Heartbeat runs for the whole client, not per session: this is what
    // gives a new session a fresh timeout window.
    inner.last_pong_ns.store(Inner::now_ns(), Ordering::Relaxed);
    let mut reader = tokio::spawn(reader_task(r, Arc::clone(inner), session.clone()));

    let result = {
        let writer = write_side(consumer, &mut w, inner, session.clone());
        let overdue = async {
            inner.cancel.cancelled().await;
            tokio::time::sleep(CLOSE_FLUSH).await;
        };
        tokio::pin!(writer);
        tokio::select! {
            r = &mut writer => r,
            r = &mut reader, if !inner.cancel.is_cancelled() => {
                // The writer is still flushing and must not be cut in the
                // middle of a frame.
                if inner.cancel.is_cancelled() {
                    let _ = tokio::time::timeout(CLOSE_FLUSH, writer).await;
                }
                r.unwrap_or(Err(ClientError::Disconnected))
            }
            _ = overdue => Err(ClientError::Timeout),
        }
    };

    session.cancel();
    let _ = w.shutdown().await;
    // Not before it is gone: it would hand old frames to the next session. A
    // closing client also waits here for the broker to read everything.
    if !reader.is_finished()
        && tokio::time::timeout(CLOSE_FLUSH, &mut reader).await.is_err()
    {
        reader.abort();
        return Err(ClientError::Timeout);
    }
    result
}

/// The writer's session: what has to be replayed, then the queue, then — if
/// the client is closing — what is left in it and a goodbye.
async fn write_side(
    consumer: &mut WriteConsumer,
    w: &mut WriteHalf,
    inner: &Inner,
    session: CancellationToken,
) -> Result<(), ClientError> {
    let mut replay = BytesMut::new();
    for frame in replay_frames(inner) {
        replay.extend_from_slice(&frame);
    }
    w.write_all(&replay).await?;

    writer_task(consumer, w, session).await?;
    if !inner.cancel.is_cancelled() {
        return Ok(());
    }
    let close_when_flushed = async {
        inner.tasks.close();
        inner.tasks.wait().await;
        inner.pool.close();
    };
    let (_, flushed) = tokio::join!(
        close_when_flushed,
        writer_task(consumer, w, CancellationToken::new())
    );
    flushed?;
    // So the server retires bindings immediately rather than waiting for
    // keepalive.
    w.write_all(&disconnect_frame()).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::ClientConfig;
    use crate::state::subscriptions::Registration;
    use crate::transport::frame::{WritePool, WRITE_QUEUE_CAP};
    use arbitro_proto::action::Action;
    use arbitro_proto::v2::header::HEADER_SIZE;

    fn registration(
        id: u32,
        dedup: Option<Arc<dyn crate::ackstore::SlotRef>>,
    ) -> Registration<'static> {
        Registration {
            consumer_id: id,
            stream_id: 1,
            fanout: false,
            dedup,
            sub_id: id,
            filter: b"",
            frame: Bytes::new(),
            opened_by: u64::from(id),
        }
    }

    /// The (re)connect sweep must send one `AckStateReq` per consumer that
    /// carries a durable ackstore slot, even when it has no outstanding
    /// deferred acks — that request is what drives the reconnect WAL purge.
    /// Consumers without a slot and without deferred acks get nothing.
    #[test]
    fn ack_state_reqs_cover_slotted_consumers() {
        let (pool, _consumer) = WritePool::new(8, WRITE_QUEUE_CAP);
        let (inner, _) = Inner::new(ClientConfig::default(), pool, None);

        // Consumer 7: durable dedup slot, no deferred acks. Consumer 8:
        // plain subscription, no slot, no deferred acks.
        let store: Arc<dyn crate::ackstore::Store> =
            Arc::new(crate::ackstore::memory::MemoryStore::new(0));
        let slot = store.slot("s", "c").unwrap();
        let _rx7 = inner.subscriptions.register(registration(7, Some(slot)));
        let _rx8 = inner.subscriptions.register(registration(8, None));

        let asked: Vec<u32> = ack_state_reqs(&inner)
            .iter()
            .map(|bytes| {
                let action = u16::from_le_bytes([bytes[0], bytes[1]]);
                assert_eq!(action, Action::AckStateReq.as_u16());
                let id = bytes[HEADER_SIZE..HEADER_SIZE + 4].try_into().unwrap();
                u32::from_le_bytes(id)
            })
            .collect();
        assert_eq!(asked, vec![7], "exactly the slotted consumer is queried");
    }

    /// A subscription whose request is still unanswered has its own frame on
    /// the way. Replaying it too would get the second one refused.
    #[test]
    fn a_subscription_still_being_opened_is_not_replayed() {
        let (pool, _consumer) = WritePool::new(8, WRITE_QUEUE_CAP);
        let (inner, _) = Inner::new(ClientConfig::default(), pool, None);
        let _rx7 = inner.subscriptions.register(registration(7, None));
        let _rx8 = inner.subscriptions.register(registration(8, None));

        let awaited = inner.expect_reply(8).unwrap();
        assert_eq!(replay_frames(&inner).len(), 1);
        drop(awaited);
        assert_eq!(replay_frames(&inner).len(), 2);
    }
}
