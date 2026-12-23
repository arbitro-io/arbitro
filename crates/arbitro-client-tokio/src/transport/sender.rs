//! Sender task — turns what the application hands over into frames, in the
//! order it did.
//!
//! The order counts: an `Unsubscribe` gives back every message that was not
//! acked before it, so an ack must never leave after it.
//!
//! It runs for the **Client lifetime** (not per-session). While the connection
//! is down the writer does not drain its ring, so it parks there and the rest
//! waits in the queue. Nothing is dropped. When the client closes, it hands
//! over what is left and ends.

use std::sync::atomic::Ordering;
use std::sync::Arc;

use bytes::Bytes;
use tokio::sync::mpsc;

use arbitro_proto::v2::ingress::ack_frame::AckFrame;
use arbitro_proto::v2::ingress::nack_frame::NackFrame;

use crate::consume::message::{AckCmd, NackCmd};
use crate::error::ClientError;
use crate::state::Inner;
use crate::transport::encode::{encode_batch_ack_v2, encode_batch_nack_v2};
use crate::transport::frame::{WriteFrame, WriteLease};

/// Most of them one wakeup takes.
const BATCH_MAX: usize = 64;

pub(crate) enum Outbound {
    Ack(AckCmd),
    Nack(NackCmd),
    Frame(Bytes),
}

pub(crate) async fn sender_task(
    mut queue: mpsc::UnboundedReceiver<Outbound>,
    inner: Arc<Inner>,
    lease: WriteLease,
) {
    let mut sender = Sender {
        inner: Arc::clone(&inner),
        lease,
        acks: Vec::with_capacity(BATCH_MAX),
        nacks: Vec::with_capacity(BATCH_MAX),
        acked: Vec::with_capacity(BATCH_MAX),
        nacked: Vec::with_capacity(BATCH_MAX),
    };
    let mut batch = Vec::with_capacity(BATCH_MAX);
    let mut closing = false;
    loop {
        tokio::select! {
            biased;
            () = inner.cancel.cancelled(), if !closing => {
                closing = true;
                queue.close();
            }
            n = queue.recv_many(&mut batch, BATCH_MAX) => {
                if n == 0 || sender.send_all(&mut batch).await.is_err() {
                    return;
                }
            }
        }
    }
}

struct Sender {
    inner: Arc<Inner>,
    lease: WriteLease,
    acks: Vec<AckCmd>,
    nacks: Vec<NackCmd>,
    /// Of one consumer, as its frame wants them.
    acked: Vec<(u64, u32)>,
    nacked: Vec<(u64, u32, u32)>,
}

impl Sender {
    /// Leaves `batch` empty. An error says that the client closed.
    async fn send_all(&mut self, batch: &mut Vec<Outbound>) -> Result<(), ClientError> {
        for next in batch.drain(..) {
            match next {
                Outbound::Ack(ack) => self.acks.push(ack),
                Outbound::Nack(nack) => self.nacks.push(nack),
                Outbound::Frame(frame) => {
                    self.settle().await?;
                    self.send(WriteFrame::Mono(frame)).await?;
                }
            }
        }
        self.settle().await
    }

    /// Send the acks and nacks gathered so far, a frame for each consumer.
    async fn settle(&mut self) -> Result<(), ClientError> {
        while let Some(consumer_id) = take_consumer(
            &mut self.acks,
            &mut self.acked,
            |c| c.consumer_id,
            |c| (c.seq, c.sub_id),
        ) {
            let seq = self.inner.seq_alloc.next();
            let frame = match self.acked[..] {
                [(acked, sub_id)] => {
                    WriteFrame::inline(&AckFrame::new(seq, consumer_id, acked, sub_id))
                }
                _ => WriteFrame::Mono(encode_batch_ack_v2(seq, consumer_id, &self.acked)),
            };
            self.send(frame).await?;
            self.inner.metrics.acks_sent.fetch_add(self.acked.len() as u64, Ordering::Relaxed);
        }
        while let Some(consumer_id) = take_consumer(
            &mut self.nacks,
            &mut self.nacked,
            |c| c.consumer_id,
            |c| (c.seq, c.sub_id, c.delay_ms),
        ) {
            let seq = self.inner.seq_alloc.next();
            let frame = match self.nacked[..] {
                // The single frame has no room for a delay.
                [(nacked, sub_id, 0)] => {
                    WriteFrame::inline(&NackFrame::new(seq, consumer_id, nacked, sub_id))
                }
                _ => WriteFrame::Mono(encode_batch_nack_v2(seq, consumer_id, &self.nacked)),
            };
            self.send(frame).await?;
            self.inner.metrics.nacks_sent.fetch_add(self.nacked.len() as u64, Ordering::Relaxed);
        }
        Ok(())
    }

    async fn send(&mut self, frame: WriteFrame) -> Result<(), ClientError> {
        let sent = self.lease.send_async(frame).await;
        sent.map_err(|_| ClientError::ChannelClosed)
    }
}

/// Move what the first one's consumer has in `batch` into `entries`, in
/// arrival order. `None`: `batch` is empty.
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::ClientConfig;
    use crate::transport::frame::{WriteConsumer, WritePool, CONTROL_QUEUE_CAP};
    use arbitro_proto::action::Action;
    use std::time::Duration;

    /// `Inner` plus its sender, and the ring a writer would drain.
    fn sender() -> (Arc<Inner>, WriteConsumer) {
        let (pool, consumer) = WritePool::new(8, 4096);
        let lease = pool.acquire_control().unwrap();
        let (inner, queue) = Inner::new(ClientConfig::default(), pool, None);
        tokio::spawn(sender_task(queue, Arc::clone(&inner), lease));
        (inner, consumer)
    }

    async fn next(consumer: &mut WriteConsumer) -> (Option<Action>, WriteFrame) {
        let frame = tokio::time::timeout(Duration::from_secs(5), consumer.recv_async());
        let frame = frame.await.expect("a frame was lost").expect("open");
        let bytes = frame.as_slice();
        (Action::from_u16(u16::from_le_bytes([bytes[0], bytes[1]])), frame)
    }

    /// Both batch frames: header, consumer u32, count u32.
    fn count(frame: &WriteFrame) -> u64 {
        u64::from(u32::from_le_bytes(frame.as_slice()[20..24].try_into().unwrap()))
    }

    /// Nobody drains the ring, as during a reconnect. Every command used to
    /// go: nacks past the channel, and up to 64 per frame past the ring.
    #[tokio::test]
    async fn nothing_is_lost_while_nobody_drains_the_ring() {
        let (inner, mut consumer) = sender();
        // Each batch of 64 names 32 consumers, so it needs 64 frames.
        let total = 40 * CONTROL_QUEUE_CAP as u32;
        for i in 0..total {
            let (seq, consumer_id) = (u64::from(i), i % 64);
            inner.ack(AckCmd { seq, consumer_id, sub_id: 1 });
            inner.nack(NackCmd { seq, consumer_id, sub_id: 1, delay_ms: 0 });
        }
        tokio::time::sleep(Duration::from_millis(50)).await;

        let (mut acks, mut nacks) = (0, 0);
        while acks < u64::from(total) || nacks < u64::from(total) {
            match next(&mut consumer).await {
                (Some(Action::Ack), _) => acks += 1,
                (Some(Action::Nack), _) => nacks += 1,
                (Some(Action::BatchAck), frame) => acks += count(&frame),
                (Some(Action::BatchNack), frame) => nacks += count(&frame),
                (other, _) => panic!("unexpected {other:?}"),
            }
        }
        inner.shut_down();
    }

    /// What was acked before a frame leaves before it, what came after it
    /// leaves after it, also when they are taken together.
    #[tokio::test]
    async fn a_frame_never_overtakes_an_ack() {
        let (inner, mut consumer) = sender();
        let goodbye = Bytes::copy_from_slice(&Action::Unsubscribe.as_u16().to_le_bytes());
        let ack = |seq| inner.ack(AckCmd { seq, consumer_id: 1, sub_id: 1 });
        ack(1);
        ack(2);
        inner.send_control(goodbye).unwrap();
        ack(3);
        let mut actions = Vec::new();
        for _ in 0..3 {
            actions.push(next(&mut consumer).await.0.unwrap());
        }
        assert_eq!(actions, [Action::BatchAck, Action::Unsubscribe, Action::Ack]);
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
