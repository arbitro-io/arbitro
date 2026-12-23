//! Frame accumulator — packs wire bytes into `RepBatch` frames, one per
//! `(connection, stream)` pair active in a drain cycle.
//!
//! **Single responsibility: wire-level grouping.** Who gets what is decided
//! in `drain/`. A frame is opened with the place its writer promised for it,
//! so a message that went into one is sure to leave.
//!
//! Buckets are pooled. `BytesMut` capacity is reused across cycles — no
//! reallocation in steady state.

use std::collections::HashMap;

use arbitro_engine_v2::types::{ConnectionId, ConsumerId, StreamId};
use arbitro_proto::action::Action;
use arbitro_proto::wire::delivery::{
    DeliveryEntryHeader, RepBatchFixed, DELIVERY_ENTRY_HEADER_SIZE,
};
use arbitro_proto::wire::envelope::{Envelope, ENVELOPE_SIZE};
use bytes::{Bytes, BytesMut};
use tokio::sync::mpsc::OwnedPermit;
use zerocopy::byteorder::little_endian::{U16, U32, U64};
use zerocopy::IntoBytes;

use crate::common::NameRegistry;

/// A frame this big takes no more entries. Clients refuse one over
/// `MAX_FRAME_BODY_BYTES`, and a few hundred large messages add up to that.
const FRAME_FULL_BYTES: usize = 1 << 20;

struct Bucket {
    body: BytesMut,
    count: u16,
    stream_id: StreamId,
    connection_id: ConnectionId,
    /// Room in the queue of the connection's writer.
    permit: Option<OwnedPermit<Bytes>>,
    /// Bytes of its last frame. The next one is likely to need as many, and
    /// growing halfway copies what is there.
    last_bytes: usize,
}

impl Bucket {
    fn new_blank() -> Self {
        Self {
            body: BytesMut::with_capacity(64 * 1024),
            count: 0,
            stream_id: StreamId(0),
            connection_id: ConnectionId(0),
            permit: None,
            last_bytes: 0,
        }
    }

    fn activate(&mut self, conn: ConnectionId, stream: StreamId, permit: OwnedPermit<Bytes>) {
        self.body.clear();
        self.body.reserve(self.last_bytes);
        self.body.extend_from_slice(&[0u8; ENVELOPE_SIZE]);
        self.body.extend_from_slice(
            RepBatchFixed {
                count: U16::new(0),
                _pad: U16::new(0),
            }
            .as_bytes(),
        );
        self.count = 0;
        self.stream_id = stream;
        self.connection_id = conn;
        self.permit = Some(permit);
    }

    #[inline]
    fn is_full(&self) -> bool {
        self.body.len() >= FRAME_FULL_BYTES || self.count == u16::MAX
    }

    /// Patch the envelope and the count in, and take the bytes out.
    fn seal(&mut self, wire_stream_id: u32) -> Bytes {
        self.last_bytes = self.body.len();
        let body_len = self.body.len() - ENVELOPE_SIZE;
        let envelope = Envelope::new(Action::RepBatch, wire_stream_id, body_len as u32, 0);
        self.body[..ENVELOPE_SIZE].copy_from_slice(envelope.as_bytes());
        self.body[ENVELOPE_SIZE..ENVELOPE_SIZE + 2].copy_from_slice(&self.count.to_le_bytes());
        self.body.split().freeze()
    }
}

/// One message on its way into a frame.
pub(in crate::shard) struct DeliveryEntry<'a> {
    pub consumer: ConsumerId,
    pub seq: u64,
    /// Which subscription of `consumer` this copy belongs to. The client keys
    /// its handles by it, and echoes it back on ack.
    pub sub_id: u32,
    pub subject: &'a [u8],
    pub reply_to: &'a [u8],
    pub payload: &'a [u8],
}

/// Mechanical wire grouper. Reused across drain cycles.
#[derive(Default)]
pub(in crate::shard) struct Accumulator {
    buckets: Vec<Bucket>,
    /// Buckets in use, in the order they were opened: that is the order the
    /// frames of one connection leave in.
    active: Vec<usize>,
    /// `(conn, stream)` → the bucket that takes its next entry.
    index: HashMap<(u64, u32), usize, foldhash::fast::FixedState>,
    free: Vec<usize>,
    /// Payload bytes gathered since the last `flush`.
    gathered: usize,
}

impl Accumulator {
    /// The frame that takes the next entry for `(conn, stream)`, if there is
    /// one with room left.
    #[inline]
    pub(in crate::shard) fn find(&self, conn: ConnectionId, stream: StreamId) -> Option<usize> {
        let idx = *self.index.get(&(conn.0, stream.raw()))?;
        (!self.buckets[idx].is_full()).then_some(idx)
    }

    pub(in crate::shard) fn open(
        &mut self,
        conn: ConnectionId,
        stream: StreamId,
        permit: OwnedPermit<Bytes>,
    ) -> usize {
        let idx = self.free.pop().unwrap_or_else(|| {
            self.buckets.push(Bucket::new_blank());
            self.buckets.len() - 1
        });
        self.buckets[idx].activate(conn, stream, permit);
        self.active.push(idx);
        self.index.insert((conn.0, stream.raw()), idx);
        idx
    }

    #[inline]
    pub(in crate::shard) fn push(&mut self, frame: usize, e: DeliveryEntry<'_>) {
        let data_len = e.subject.len() + e.reply_to.len() + e.payload.len();
        let header = DeliveryEntryHeader {
            consumer_id: U32::new(e.consumer.0),
            seq: U64::new(e.seq),
            subj_len: U16::new(e.subject.len() as u16),
            reply_len: U16::new(e.reply_to.len() as u16),
            data_len: U32::new(data_len as u32),
            sub_id: U32::new(e.sub_id),
        };
        let bucket = &mut self.buckets[frame];
        // Reserve once, then extend directly: one memcpy per slice.
        bucket.body.reserve(DELIVERY_ENTRY_HEADER_SIZE + data_len);
        bucket.body.extend_from_slice(header.as_bytes());
        bucket.body.extend_from_slice(e.subject);
        bucket.body.extend_from_slice(e.reply_to);
        bucket.body.extend_from_slice(e.payload);
        bucket.count += 1;
        self.gathered += data_len;
    }

    #[inline]
    pub(in crate::shard) fn gathered(&self) -> usize {
        self.gathered
    }

    /// Send every open frame to its writer. The room for it is already there.
    pub(in crate::shard) fn flush(&mut self, names: &NameRegistry) {
        for idx in self.active.drain(..) {
            let b = &mut self.buckets[idx];
            self.free.push(idx);
            let Some(permit) = b.permit.take().filter(|_| b.count > 0) else {
                continue;
            };
            crate::lifecycle_trace!("30_send_bytes_done", b.connection_id.0, b.count as u64, "shard");
            let wire_stream_id = names
                .stream_wire(b.stream_id)
                .unwrap_or_else(|| b.stream_id.raw());
            permit.send(b.seal(wire_stream_id));
        }
        self.index.clear();
        self.gathered = 0;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arbitro_proto::wire::delivery::RepBatchView;
    use tokio::sync::mpsc;
    use zerocopy::FromBytes;

    const STREAM: StreamId = StreamId(1);

    fn entry(seq: u64, payload: &[u8]) -> DeliveryEntry<'_> {
        DeliveryEntry {
            consumer: ConsumerId(7),
            seq,
            sub_id: 3,
            subject: b"demo.topic",
            reply_to: b"",
            payload,
        }
    }

    /// What the drain does for each message.
    fn add(
        acc: &mut Accumulator,
        tx: &mpsc::Sender<Bytes>,
        conn: u64,
        stream: StreamId,
        e: DeliveryEntry<'_>,
    ) {
        let conn = ConnectionId(conn);
        let frame = acc.find(conn, stream).unwrap_or_else(|| {
            let permit = tx.clone().try_reserve_owned().expect("room");
            acc.open(conn, stream, permit)
        });
        acc.push(frame, e);
    }

    fn received(rx: &mut mpsc::Receiver<Bytes>) -> Vec<Bytes> {
        std::iter::from_fn(|| rx.try_recv().ok()).collect()
    }

    fn seqs(frame: &Bytes) -> Vec<u64> {
        let view = RepBatchView::new(&frame[ENVELOPE_SIZE..]);
        view.entries().map(|e| e.seq).collect()
    }

    #[test]
    fn one_frame_per_connection_and_stream() {
        let (tx, mut rx) = mpsc::channel(8);
        let mut acc = Accumulator::default();
        for seq in 1..=4 {
            for conn in 1..=2 {
                add(&mut acc, &tx, conn, STREAM, entry(seq, b"hello"));
            }
        }
        add(&mut acc, &tx, 1, StreamId(2), entry(5, b"hello"));

        acc.flush(&NameRegistry::default());
        let frames = received(&mut rx);
        let each = [vec![1, 2, 3, 4], vec![1, 2, 3, 4], vec![5]];
        assert_eq!(frames.iter().map(seqs).collect::<Vec<_>>(), each);
    }

    #[test]
    fn a_frame_carries_its_envelope_and_the_message() {
        let (tx, mut rx) = mpsc::channel(1);
        let mut acc = Accumulator::default();
        add(&mut acc, &tx, 1, STREAM, entry(42, b"hello"));
        acc.flush(&NameRegistry::default());

        let frame = received(&mut rx).remove(0);
        let envelope = Envelope::ref_from_bytes(&frame[..ENVELOPE_SIZE]).unwrap();
        assert_eq!(envelope.action.get(), Action::RepBatch.as_u16());
        let view = RepBatchView::new(&frame[ENVELOPE_SIZE..]);
        let e = view.entries().next().unwrap();
        assert_eq!((e.consumer_id, e.seq, e.sub_id), (7, 42, 3));
        assert_eq!((e.subject, e.payload), (&b"demo.topic"[..], &b"hello"[..]));
    }

    #[test]
    fn large_messages_go_in_several_frames() {
        let (tx, mut rx) = mpsc::channel(8);
        let mut acc = Accumulator::default();
        let big = vec![0u8; FRAME_FULL_BYTES * 2 / 3];
        for seq in 1..=5 {
            add(&mut acc, &tx, 1, STREAM, entry(seq, &big));
        }
        assert_eq!(acc.gathered(), 5 * (big.len() + 10));
        acc.flush(&NameRegistry::default());
        let frames = received(&mut rx);
        assert_eq!(frames.iter().map(seqs).collect::<Vec<_>>(), [vec![1, 2], vec![3, 4], vec![5]]);
        assert_eq!(acc.gathered(), 0);
    }

    #[test]
    fn buckets_are_reused() {
        let (tx, mut rx) = mpsc::channel(8);
        let mut acc = Accumulator::default();
        for _ in 0..3 {
            for conn in 1..=4 {
                add(&mut acc, &tx, conn, STREAM, entry(1, b"hello"));
            }
            acc.flush(&NameRegistry::default());
            assert_eq!(received(&mut rx).len(), 4);
        }
        assert_eq!(acc.buckets.len(), 4);
    }
}
