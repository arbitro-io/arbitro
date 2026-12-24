//! Reader task — `BytesMut + read_buf + split_to`. v2 framing.
//!
//! Decodes by `Header.action` and routes to the correct handler (see
//! [`dispatch`]). Nothing here waits for the application: a message goes into
//! its subscription's queue, a cron handler into a task of its own. The one
//! place the reader stops is between two frames, while going on would only
//! pile up what nobody takes — [`Backlog`](crate::state::backlog::Backlog).

use std::sync::atomic::Ordering;
use std::sync::Arc;

use bytes::{Bytes, BytesMut};
use tokio::io::{AsyncRead, AsyncReadExt};
use tokio_util::sync::CancellationToken;
use tracing::warn;
use zerocopy::{FromBytes, IntoBytes};

use arbitro_proto::action::Action;
use arbitro_proto::error::{ErrorCode, ProtoError};
use arbitro_proto::v2::cold::{ColdBody, RepSubscribeBatch};
use arbitro_proto::v2::egress::rep_frame::RepErrFrame;
use arbitro_proto::v2::header::{Header, HEADER_SIZE, MAX_FRAME_BODY_BYTES};
use arbitro_proto::wire::envelope::Envelope;

use crate::ackstore::broker::on_ack_state;
use crate::consume::demux;
use crate::error::ClientError;
use crate::state::Inner;

/// Initial read buffer capacity.
const READ_BUF_INITIAL: usize = 64 * 1024;

pub(crate) async fn reader_task<R: AsyncRead + Unpin>(
    mut r: R,
    inner: Arc<Inner>,
    cancel: CancellationToken,
) -> Result<(), ClientError> {
    let mut buf = BytesMut::with_capacity(READ_BUF_INITIAL);
    tokio::select! {
        biased;
        _ = cancel.cancelled() => {}
        ended = read_frames(&mut r, &mut buf, &inner) => return ended,
    }
    if inner.cancel.is_cancelled() {
        discard_rest(&mut r, buf).await?;
    }
    Ok(())
}

async fn read_frames<R: AsyncRead + Unpin>(
    r: &mut R,
    buf: &mut BytesMut,
    inner: &Arc<Inner>,
) -> Result<(), ClientError> {
    loop {
        if r.read_buf(buf).await? == 0 {
            return Err(ClientError::Disconnected);
        }
        while let Some(frame) = next_frame(buf)? {
            if dispatch(inner, frame)? {
                inner
                    .backlog
                    .hold_while(|mark| inner.must_stop_reading(mark))
                    .await;
            }
        }
    }
}

/// Read until the broker hangs up. Closing a socket with unread bytes resets
/// it, and the reset throws away what the broker had not read yet.
async fn discard_rest<R: AsyncRead + Unpin>(
    r: &mut R,
    mut buf: BytesMut,
) -> Result<(), ClientError> {
    loop {
        buf.clear();
        if r.read_buf(&mut buf).await? == 0 {
            return Ok(());
        }
    }
}

/// Cut one whole frame off the front, or `None` until the rest of it arrives.
fn next_frame(buf: &mut BytesMut) -> Result<Option<Bytes>, ClientError> {
    let Ok((header, _)) = Header::ref_from_prefix(buf) else {
        return Ok(None);
    };
    // Deliveries have a header of their own. Both begin with the action.
    let msg_len = match Action::from_u16(header.action.get()) {
        Some(Action::RepBatch | Action::FanoutBatch) => match Envelope::ref_from_prefix(buf) {
            Ok((envelope, _)) => envelope.msg_len.get(),
            Err(_) => return Ok(None),
        },
        _ => header.msg_len.get(),
    } as usize;
    if msg_len > MAX_FRAME_BODY_BYTES {
        return Err(ClientError::Proto(ProtoError::InvalidLength));
    }
    let total = HEADER_SIZE + msg_len;
    if buf.len() < total {
        buf.reserve(total - buf.len());
        return Ok(None);
    }
    Ok(Some(buf.split_to(total).freeze()))
}

/// Act on one frame. `true` when it left enough queued to ask whether to go
/// on reading; an error ends the session.
fn dispatch(inner: &Arc<Inner>, frame: Bytes) -> Result<bool, ClientError> {
    let Ok((header, _)) = Header::ref_from_prefix(&frame) else {
        return Err(ClientError::Proto(ProtoError::InvalidLength));
    };
    let (action, seq) = (header.action.get(), header.seq.get());

    match Action::from_u16(action) {
        Some(Action::RepBatch | Action::FanoutBatch) => {
            return demux::dispatch_batch_deliver(&frame, inner);
        }
        Some(Action::Deliver) => return demux::dispatch_deliver(&frame, inner),

        // Lists carry their own action code rather than RepOk; the caller
        // decodes the body either way.
        Some(Action::RepOk | Action::ListStreams | Action::ListConsumers) => {
            inner.pending.complete_ok(seq, frame.slice(HEADER_SIZE..));
        }
        Some(Action::RepSubscribeBatch) => on_batch_reply(inner, seq, frame.slice(HEADER_SIZE..))?,
        Some(Action::RepError) => on_error_reply(inner, seq, &frame),

        Some(Action::Pong) => {
            let now = Inner::now_ns();
            let sent = inner.last_ping_ns.load(Ordering::Relaxed);
            inner.last_pong_ns.store(now, Ordering::Relaxed);
            inner
                .metrics
                .last_pong_rtt_ns
                .store(now.saturating_sub(sent), Ordering::Relaxed);
        }
        // Unanswered, the broker takes this connection for a dead one and
        // evicts it after its idle timeout.
        Some(Action::Ping) => {
            let pong = Header::new(Action::Pong.as_u16(), 0, seq);
            inner.send_control(Bytes::copy_from_slice(pong.as_bytes()))?;
        }

        Some(Action::CronFire) => crate::cron::on_cron_fire(&frame, inner)?,
        Some(Action::AckStateRep) => on_ack_state(inner, &frame),

        _ => {
            let seen = inner.metrics.unknown_frames.fetch_add(1, Ordering::Relaxed);
            // Once per connection: the same broker will keep sending them.
            if seen == 0 {
                warn!(
                    action = format_args!("0x{action:04x}"),
                    "the broker sent a frame this client does not know — ignored; \
                     is the client older than the broker?"
                );
            }
        }
    }
    Ok(false)
}

/// Nobody waits for the reply to what a reconnect replays. It names only the
/// subscriptions that were refused.
fn on_batch_reply(inner: &Inner, seq: u64, body: Bytes) -> Result<(), ClientError> {
    if inner.pending.complete_ok(seq, body.clone()) {
        return Ok(());
    }
    let reply = RepSubscribeBatch::decode_body(&body)
        .map_err(|_| ClientError::Proto(ProtoError::InvalidLength))?;
    for refused in reply.errors {
        end_refused(inner, refused.subscription_id, refused.code);
    }
    Ok(())
}

/// It is not open on the broker: end it, so its reader does not wait forever.
fn end_refused(inner: &Inner, sub_id: u32, code: u16) {
    if let Some(consumer_id) = inner.subscriptions.remove(sub_id) {
        tracing::error!(
            consumer_id,
            sub_id,
            error = %ClientError::from_wire_code(code),
            "the broker refused to reopen a subscription after a reconnect; \
             it ends here and its `recv()` returns `None`"
        );
    }
}

fn on_error_reply(inner: &Arc<Inner>, seq: u64, frame: &Bytes) {
    // A truncated body still answers the request, with an unknown code.
    let code = RepErrFrame::ref_from_prefix(frame)
        .map(|(rep, _)| rep.body.error_code.get())
        .unwrap_or(0);

    // Auth rejections are terminal and must be classified by CODE, not by
    // correlation: the broker sends them from the handshake with `seq = 0`,
    // which matches no pending request, so routing them normally drops them
    // silently. The connection then looks like an ordinary drop and the
    // supervisor redials forever with a credential that will never work —
    // hammering the broker once per backoff, with nothing in the logs
    // explaining why.
    if matches!(
        ErrorCode::from_u16(code),
        Some(ErrorCode::AuthFailed | ErrorCode::AuthRequired)
    ) {
        tracing::error!(
            error_code = format_args!("0x{code:04x}"),
            "broker rejected authentication — not reconnecting; \
             check `auth_token` / ARBITRO_TOKEN against the broker's \
             ARBITRO_AUTH_TOKEN or ARBITRO_AUTH_USERS"
        );
        // Ends the whole client, not just this session: only a config change
        // can fix a wrong token.
        inner.shut_down();
        return;
    }

    if inner.pending.complete_err(seq, code) {
        return;
    }
    // A replay again, and nothing of it is open.
    for sub_id in inner.subscriptions.opened_by(seq) {
        end_refused(inner, sub_id, code);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::ClientConfig;
    use crate::transport::frame::{WritePool, WRITE_QUEUE_CAP};
    use std::time::Duration;
    use tokio::io::AsyncWriteExt;

    /// A minimal `Inner` (no real connection).
    fn make_inner() -> Arc<Inner> {
        let (pool, _consumer) = WritePool::new(8, WRITE_QUEUE_CAP);
        Inner::new(ClientConfig::default(), pool, None).0
    }

    /// Build a raw v2 frame bytes for the given action + seq + body.
    fn make_frame(action: Action, seq: u64, body: &[u8]) -> Vec<u8> {
        let mut buf = vec![0u8; HEADER_SIZE];
        buf[0..2].copy_from_slice(&action.as_u16().to_le_bytes());
        // [2] flags = 0, [3] entry_flags = 0
        buf[4..8].copy_from_slice(&(body.len() as u32).to_le_bytes());
        buf[8..16].copy_from_slice(&seq.to_le_bytes());
        buf.extend_from_slice(body);
        buf
    }

    /// Run the reader over `frame` until it ends by itself.
    async fn read_one(frame: &[u8]) -> (Arc<Inner>, Result<(), ClientError>) {
        let inner = make_inner();
        let (mut peer, ours) = tokio::io::duplex(1024);
        peer.write_all(frame).await.unwrap();
        let reader = reader_task(ours, Arc::clone(&inner), inner.cancel.clone());
        let ended = tokio::time::timeout(Duration::from_secs(2), reader)
            .await
            .expect("the reader kept waiting");
        (inner, ended)
    }

    /// AUDIT N-13. The reader reserved whatever `msg_len` a peer announced
    /// (a wire u32, up to 4 GiB) and waited for it.
    #[tokio::test]
    async fn a_frame_length_past_the_protocol_ceiling_is_refused() {
        let mut header = make_frame(Action::RepOk, 1, &[]);
        header[4..8].copy_from_slice(&u32::MAX.to_le_bytes());
        let (_, ended) = read_one(&header).await;
        assert!(matches!(ended, Err(ClientError::Proto(_))), "got {ended:?}");
    }

    /// The broker counts every entry of a batch as delivered. Skipping the
    /// ones that do not parse would leave them in flight forever.
    #[tokio::test]
    async fn a_batch_that_does_not_add_up_ends_the_session() {
        let mut frame = make_frame(Action::RepBatch, 0, &[]);
        frame[8..12].copy_from_slice(&8u32.to_le_bytes());
        // Three entries announced, four bytes sent.
        frame.extend_from_slice(&[3, 0, 0, 0, 1, 2, 3, 4]);
        let (_, ended) = read_one(&frame).await;
        assert!(matches!(ended, Err(ClientError::Proto(_))), "got {ended:?}");
    }

    #[tokio::test]
    async fn an_unknown_frame_is_counted_and_skipped() {
        let mut frame = make_frame(Action::Ping, 0, b"later");
        frame[0..2].copy_from_slice(&0x7FFFu16.to_le_bytes());
        let inner = make_inner();
        let (mut peer, ours) = tokio::io::duplex(1024);
        let slot = inner.pending.register(9).unwrap();
        tokio::spawn(reader_task(ours, Arc::clone(&inner), inner.cancel.clone()));

        peer.write_all(&frame).await.unwrap();
        peer.write_all(&make_frame(Action::RepOk, 9, &[0; 8])).await.unwrap();
        slot.wait(Duration::from_secs(2)).await.expect("the next frame");
        assert_eq!(inner.metrics.snapshot().unknown_frames, 1);
        inner.shut_down();
    }

    /// Feed a frame split across two writes; the reader must reassemble it
    /// into exactly one dispatch call and resolve the pending slot.
    #[tokio::test]
    async fn partial_frame_split_to_handles_boundary() {
        let inner = make_inner();
        let slot = inner.pending.register(55).unwrap();
        let frame = make_frame(Action::RepOk, 55, &[0u8; 8]);
        let (mut peer, ours) = tokio::io::duplex(1024);
        tokio::spawn(reader_task(ours, Arc::clone(&inner), inner.cancel.clone()));

        // Only part of the header first.
        peer.write_all(&frame[..8]).await.unwrap();
        tokio::time::sleep(Duration::from_millis(5)).await;
        peer.write_all(&frame[8..]).await.unwrap();

        let reply = slot.wait(Duration::from_secs(2)).await.expect("RepOk");
        assert_eq!(reply.len(), 8);
        inner.shut_down();
    }
}
