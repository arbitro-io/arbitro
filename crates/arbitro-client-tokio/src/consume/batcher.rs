//! The two tasks that turn `Message::ack()` / `nack()` calls into frames.
//!
//! Both run for the **Client lifetime** (not per-session). While the
//! connection is down the writer does not drain their ring, so they park on
//! it holding what they have: acks then pile up in their channel and defer to
//! the hot layer, nacks wait in theirs. Nothing is dropped. When the client
//! closes, each hands over what is left and ends.

use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::mpsc;
use tracing::warn;

use arbitro_proto::v2::ingress::ack_frame::AckFrame;
use arbitro_proto::v2::ingress::nack_frame::NackFrame;

use crate::consume::message::{AckCmd, NackCmd};
use crate::state::Inner;
use crate::transport::encode::{encode_ack_batch_v2, encode_batch_ack_v2, encode_batch_nack_v2};
use crate::transport::frame::{WriteFrame, WriteLease};

/// Most commands one wakeup turns into frames.
const BATCH_MAX: usize = 64;
/// How often the deferred-ack sweep tick fires.
const SWEEP_TICK: Duration = Duration::from_millis(100);
/// TTL-expiry check runs once every this many ticks (~60s at `SWEEP_TICK`).
const EXPIRE_EVERY_TICKS: u32 = 600;

/// Split `batch` by consumer, in arrival order: each consumer gets its own
/// frame. Calls `emit(consumer_id, entries)` and leaves `batch` empty.
fn take_consumer<C, E>(
    batch: &mut Vec<C>,
    entries: &mut Vec<E>,
    consumer_of: impl Fn(&C) -> u32,
    entry_of: impl Fn(&C) -> E,
) -> Option<u32> {
    let consumer_id = consumer_of(batch.first()?);
    entries.clear();
    batch.retain(|c| {
        let mine = consumer_of(c) == consumer_id;
        if mine {
            entries.push(entry_of(c));
        }
        !mine
    });
    Some(consumer_id)
}

/// Batches acks into `AckFrame` / `BatchAckFrame`. Also services the
/// ack-reliability hot layer: deferred acks are flushed on a timer and
/// TTL-expired periodically.
pub(crate) async fn ack_batcher_task(
    mut rx: mpsc::Receiver<AckCmd>,
    inner: Arc<Inner>,
    mut lease: WriteLease,
) {
    let mut sweep = tokio::time::interval(SWEEP_TICK);
    sweep.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut ticks_since_expire: u32 = 0;
    let mut batch: Vec<AckCmd> = Vec::with_capacity(BATCH_MAX);
    let mut entries: Vec<(u64, u32)> = Vec::with_capacity(BATCH_MAX);
    let mut closing = false;

    loop {
        tokio::select! {
            biased;
            _ = inner.cancel.cancelled(), if !closing => {
                closing = true;
                rx.close();
            }
            n = rx.recv_many(&mut batch, BATCH_MAX) => {
                if n == 0 {
                    return;
                }
                while let Some(consumer_id) = take_consumer(
                    &mut batch, &mut entries, |c| c.consumer_id, |c| (c.seq, c.sub_id),
                ) {
                    let seq = inner.seq_alloc.next();
                    let frame = match entries[..] {
                        [(acked, sub_id)] => {
                            WriteFrame::inline(&AckFrame::new(seq, consumer_id, acked, sub_id))
                        }
                        _ => WriteFrame::Mono(encode_batch_ack_v2(seq, consumer_id, &entries)),
                    };
                    if lease.send_async(frame).await.is_err() {
                        return;
                    }
                    inner.metrics.acks_sent.fetch_add(entries.len() as u64, Ordering::Relaxed);
                }
            }
            _ = sweep.tick() => {
                if !sweep_deferred(&inner, &mut lease).await {
                    return;
                }
                ticks_since_expire += 1;
                if ticks_since_expire >= EXPIRE_EVERY_TICKS {
                    ticks_since_expire = 0;
                    expire_deferred(&inner);
                }
            }
        }
    }
}

/// Send every consumer's deferred acks again. They stay in the hot set until
/// `AckBatchResp` (transport::reader dispatch) confirms them. `false` when
/// the client closed.
async fn sweep_deferred(inner: &Inner, lease: &mut WriteLease) -> bool {
    for (consumer_id, generation) in inner.ackrel.active_consumers() {
        let seqs = inner.ackrel.drain_ascending(consumer_id, 1000);
        if seqs.is_empty() {
            continue;
        }
        let seq = inner.seq_alloc.next();
        let frame = encode_ack_batch_v2(seq, consumer_id, generation, 0, &seqs);
        if lease.send_async(WriteFrame::Mono(frame)).await.is_err() {
            return false;
        }
    }

    // Durable dedup: flush buffered ack records to disk each tick so a crash
    // loses at most `SWEEP_TICK` of recorded acks.
    if let Some(Err(e)) = inner.ack_store.as_ref().map(|s| s.sync()) {
        inner.metrics.ackstore_errors.fetch_add(1, Ordering::Relaxed);
        warn!(error = %e, "ackstore: periodic sync failed");
    }
    true
}

fn expire_deferred(inner: &Inner) {
    let now = Inner::unix_ms();
    let cutoff = now.saturating_sub(inner.cfg.ack_pending_ttl.as_millis() as u64);
    let expired = inner.ackrel.expire(cutoff, now);
    if expired > 0 {
        inner.metrics.acks_expired.fetch_add(u64::from(expired), Ordering::Relaxed);
        warn!(expired, "ack-batcher: TTL-expired deferred acks dropped unpersisted");
    }
}

/// Batches nacks into `NackFrame` / `BatchNackFrame`.
pub(crate) async fn nack_batcher_task(
    mut rx: mpsc::UnboundedReceiver<NackCmd>,
    inner: Arc<Inner>,
    mut lease: WriteLease,
) {
    let mut batch: Vec<NackCmd> = Vec::with_capacity(BATCH_MAX);
    let mut entries: Vec<(u64, u32, u32)> = Vec::with_capacity(BATCH_MAX);
    let mut closing = false;

    loop {
        tokio::select! {
            biased;
            _ = inner.cancel.cancelled(), if !closing => {
                closing = true;
                rx.close();
            }
            n = rx.recv_many(&mut batch, BATCH_MAX) => {
                if n == 0 {
                    return;
                }
                while let Some(consumer_id) = take_consumer(
                    &mut batch, &mut entries, |c| c.consumer_id, |c| (c.seq, c.sub_id, c.delay_ms),
                ) {
                    let seq = inner.seq_alloc.next();
                    let frame = match entries[..] {
                        // The single frame has no room for a delay.
                        [(nacked, sub_id, 0)] => {
                            WriteFrame::inline(&NackFrame::new(seq, consumer_id, nacked, sub_id))
                        }
                        _ => WriteFrame::Mono(encode_batch_nack_v2(seq, consumer_id, &entries)),
                    };
                    if lease.send_async(frame).await.is_err() {
                        return;
                    }
                    inner.metrics.nacks_sent.fetch_add(entries.len() as u64, Ordering::Relaxed);
                }
            }
        }
    }
}

/// Sends the frames handed to `Inner::send_control`, one ring, in order.
pub(crate) async fn control_sender_task(
    mut rx: mpsc::UnboundedReceiver<WriteFrame>,
    inner: Arc<Inner>,
    mut lease: WriteLease,
) {
    let mut closing = false;
    loop {
        tokio::select! {
            biased;
            _ = inner.cancel.cancelled(), if !closing => {
                closing = true;
                rx.close();
            }
            frame = rx.recv() => {
                let Some(frame) = frame else { return };
                if lease.send_async(frame).await.is_err() {
                    return;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::ClientConfig;
    use crate::transport::frame::{WriteConsumer, WritePool, CONTROL_QUEUE_CAP};
    use arbitro_proto::action::Action;

    /// `Inner` plus both batchers, and the ring a writer would drain.
    fn batchers() -> (Arc<Inner>, WriteConsumer) {
        let (pool, consumer) = WritePool::new(8, 4096);
        let ack_lease = pool.acquire_control().unwrap();
        let nack_lease = pool.acquire_control().unwrap();
        let (inner, inputs) = Inner::new(ClientConfig::default(), pool, None);
        tokio::spawn(ack_batcher_task(inputs.ack, Arc::clone(&inner), ack_lease));
        tokio::spawn(nack_batcher_task(inputs.nack, Arc::clone(&inner), nack_lease));
        (inner, consumer)
    }

    fn count(frame: &WriteFrame, single: Action) -> u64 {
        let bytes = frame.as_slice();
        let action = u16::from_le_bytes([bytes[0], bytes[1]]);
        if action == single.as_u16() {
            return 1;
        }
        // Both batch frames: header, consumer u32, count u32.
        u64::from(u32::from_le_bytes(bytes[20..24].try_into().unwrap()))
    }

    /// Nobody drains the ring, as during a reconnect. Every command used to
    /// go: nacks past the channel, and up to 64 per frame past the ring.
    #[tokio::test]
    async fn nothing_is_lost_while_nobody_drains_the_ring() {
        let (inner, mut consumer) = batchers();
        // Each batch of 64 names 64 consumers, so it needs 64 frames.
        let total = 40 * CONTROL_QUEUE_CAP as u32;
        for i in 0..total {
            let (seq, consumer_id) = (u64::from(i), i % 64);
            inner.ack(AckCmd { seq, consumer_id, sub_id: 1 });
            inner.nack(NackCmd { seq, consumer_id, sub_id: 1, delay_ms: 0 });
        }
        tokio::time::sleep(Duration::from_millis(50)).await;

        let (mut acks, mut nacks) = (0, 0);
        while acks < u64::from(total) || nacks < u64::from(total) {
            let frame = tokio::time::timeout(Duration::from_secs(5), consumer.recv_async())
                .await
                .unwrap_or_else(|_| panic!("lost: {acks} acks and {nacks} nacks of {total}"))
                .expect("open");
            match Action::from_u16(u16::from_le_bytes([frame.as_slice()[0], frame.as_slice()[1]])) {
                Some(Action::Ack | Action::BatchAck) => acks += count(&frame, Action::Ack),
                Some(Action::Nack | Action::BatchNack) => nacks += count(&frame, Action::Nack),
                other => panic!("unexpected {other:?}"),
            }
        }
        inner.shut_down();
    }

    #[test]
    fn a_batch_is_split_by_consumer_in_order() {
        let mut batch = vec![(7, 1), (8, 2), (7, 3)];
        let mut entries = Vec::new();
        let mut take = |b: &mut Vec<(u32, u64)>| {
            take_consumer(b, &mut entries, |c| c.0, |c| c.1).map(|id| (id, entries.clone()))
        };
        assert_eq!(take(&mut batch), Some((7, vec![1, 3])));
        assert_eq!(take(&mut batch), Some((8, vec![2])));
        assert_eq!(take(&mut batch), None);
    }
}
