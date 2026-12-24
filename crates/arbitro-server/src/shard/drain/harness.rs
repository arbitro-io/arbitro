//! For tests: the drain together with the command worker, one turn at a time.

use std::sync::atomic::{AtomicU32, AtomicU64};

use arbitro_engine_v2::catalog::{ConsumerConfig, StreamConfig, SubscriptionConfig};
use arbitro_engine_v2::types::*;
use arbitro_proto::wire::delivery::RepBatchView;
use arbitro_proto::wire::envelope::ENVELOPE_SIZE;
use arbitro_store::*;
use bytes::Bytes;
use tokio::sync::mpsc::{channel, Receiver, Sender};
use tokio::sync::oneshot;

use super::*;
use crate::shard::command::{AckCmd, DrainConnectionCmd, Ending, NackCmd, UnsubscribeCmd};
use crate::shard::place::filters;
use crate::shard::subscriptions::Asked;
use crate::shard::worker::tests::{ack, test_shard};
use crate::shard::worker::CommandWorker;

pub const STREAM: StreamId = StreamId(1);

/// Counts who comes looking and what they read, and cannot read one message
/// when told so.
#[derive(Clone, Default)]
pub struct Watch {
    looks: Arc<AtomicU32>,
    pub reads: Arc<AtomicU64>,
    pub broken: Arc<AtomicU64>,
}

struct Watched(MemoryStore, Watch);

impl Watched {
    fn check(&self, seqs: std::ops::Range<u64>) -> Result<(), StoreError> {
        match seqs.contains(&self.1.broken.load(Ordering::Relaxed)) {
            true => Err(StoreError::Io(std::io::ErrorKind::InvalidData)),
            false => Ok(()),
        }
    }
}

type OnEntry<'a> = &'a mut dyn FnMut(&Entry<'_>);

impl Store for Watched {
    fn check(&self, e: &EntryRef<'_>) -> Result<(), StoreError> {
        self.0.check(e)
    }
    fn append(&mut self, e: EntryRef<'_>, at: u64) -> Result<u64, StoreError> {
        self.0.append(e, at)
    }
    fn append_batch(&mut self, e: &[EntryRef<'_>], at: u64) -> Result<u64, StoreError> {
        self.0.append_batch(e, at)
    }
    fn read(&self, seq: u64) -> Result<Option<Entry<'_>>, StoreError> {
        self.0.read(seq)
    }
    fn read_range(&self, from: u64, to: u64) -> Result<Vec<Entry<'_>>, StoreError> {
        self.0.read_range(from, to)
    }
    fn get(&self, seq: u64, f: OnEntry<'_>) -> Result<bool, StoreError> {
        self.check(seq..seq + 1)?;
        self.0.get(seq, f)
    }
    /// Like a file with a bad page: what is ahead of it was read.
    fn for_each(&self, from: u64, to: u64, f: OnEntry<'_>) -> Result<(), StoreError> {
        let good = self.1.broken.load(Ordering::Relaxed).clamp(from, to);
        let up_to = if self.check(from..to).is_err() { good } else { to };
        self.1.reads.fetch_add(up_to - from, Ordering::Relaxed);
        self.0.for_each(from, up_to, f)?;
        self.check(from..to)
    }
    fn seek(&self, seq: u64) -> Option<u64> {
        self.0.seek(seq)
    }
    fn purge(&mut self) -> u64 {
        self.0.purge()
    }
    fn drain(&mut self, stream: u32, subject: &[u8]) -> u64 {
        self.0.drain(stream, subject)
    }
    fn tombstone(&mut self, seqs: &[u64]) -> u64 {
        self.0.tombstone(seqs)
    }
    fn trim_stream(&mut self, stream: u32, keep: &Keep, budget: u64) -> u64 {
        self.0.trim_stream(stream, keep, budget)
    }
    fn reclaim(&mut self) -> u64 {
        self.0.reclaim()
    }
    fn skip_to(&mut self, seq: u64) {
        self.0.skip_to(seq)
    }
    fn info(&self) -> StoreInfo {
        self.1.looks.fetch_add(1, Ordering::Relaxed);
        self.0.info()
    }
    fn stream_usage(&self, stream: u32) -> StreamUsage {
        self.0.stream_usage(stream)
    }
}

pub struct Shard {
    pub w: CommandWorker,
    pub drain: DrainWorker,
    pub watch: Watch,
    subscriptions: u32,
}

impl Shard {
    pub fn new(stall_evict_ms: u64) -> Self {
        let watch = Watch::default();
        let store = Watched(MemoryStore::new(), watch.clone());
        let config = DrainConfig {
            max_feed: 1024,
            stall_evict_ms,
        };
        let (mut w, parts) = test_shard(Box::new(store), config);
        let stream = StreamConfig {
            id: STREAM,
            name: b"s".to_vec(),
        };
        w.engine.create_stream(stream).unwrap();
        let drain = DrainWorker::new(parts);
        Self {
            w,
            drain,
            watch,
            subscriptions: 0,
        }
    }

    pub fn consumer(&mut self, id: u32, max_inflight: u32, ack_policy: AckPolicy) {
        self.consumer_in(QueueId(0), id, max_inflight, ack_policy);
    }

    pub fn consumer_in(&mut self, queue_id: QueueId, id: u32, max_inflight: u32, ack_policy: AckPolicy) {
        let config = ConsumerConfig {
            id: ConsumerId(id),
            queue_id,
            stream_id: STREAM,
            durable: true,
            ack_policy,
            max_inflight,
            ack_wait_ms: 0,
            max_nack: 0,
            filter: Box::default(),
        };
        self.w.engine.create_consumer(config).unwrap();
    }

    /// On a connection of its own, whose writer has `room` for that many
    /// frames.
    pub fn subscribe(&mut self, conn: u64, consumer: u32, room: usize) -> Receiver<Bytes> {
        self.subscribe_to(vec![], conn, consumer, room)
    }

    pub fn subscribe_to(
        &mut self,
        of: Vec<Vec<u8>>,
        conn: u64,
        consumer: u32,
        room: usize,
    ) -> Receiver<Bytes> {
        let (tx, rx) = channel(room);
        self.subscribe_over(&tx, of, conn, consumer);
        rx
    }

    /// Over the writer that `conn` has.
    pub fn subscribe_over(
        &mut self,
        tx: &Sender<Bytes>,
        of: Vec<Vec<u8>>,
        conn: u64,
        consumer: u32,
    ) -> SubscriptionId {
        self.subscriptions += 1;
        let (connection_id, consumer_id) = (ConnectionId(conn), ConsumerId(consumer));
        let subscription_id = SubscriptionId(self.subscriptions);
        self.w.engine.open_connection(connection_id, NodeId(1));
        let config = SubscriptionConfig {
            id: subscription_id,
            external_id: self.subscriptions,
            stream_id: STREAM,
            consumer_id,
            filters: of.clone(),
        };
        self.w.engine.create_subscription(config).unwrap();
        let asked = Asked {
            connection_id,
            consumer_id,
            subscription_id,
            filters: filters(of),
            origin: 1,
        };
        assert!(self.w.attach(asked, tx.clone()));
        subscription_id
    }

    pub fn publish(&self, count: usize) {
        self.publish_to(STREAM, b"s.a", count);
    }

    pub fn publish_to(&self, stream: StreamId, subject: &[u8], count: usize) {
        for _ in 0..count {
            let entry = EntryRef {
                stream_id: stream.raw(),
                subject,
                payload: b"p",
                flags: 0,
                deliver_at_ms: 0,
            };
            self.w.store.lock().append(entry, 1).unwrap();
        }
    }

    pub fn publish_each(&self, subjects: &[&str]) {
        subjects.iter().for_each(|subject| self.publish_to(STREAM, subject.as_bytes(), 1));
    }

    pub fn disconnect(&mut self, conn: u64) {
        let (reply, _) = oneshot::channel();
        let connection_id = ConnectionId(conn);
        self.w.handle_drain_connection(DrainConnectionCmd { connection_id, reply });
    }

    pub fn unsubscribe(&mut self, conn: u64, consumer: u32, only: SubscriptionId) {
        let (reply, _) = oneshot::channel();
        let ending = vec![Ending { consumer_id: ConsumerId(consumer), only: Some(only) }];
        let connection_id = ConnectionId(conn);
        self.w.handle_unsubscribe(UnsubscribeCmd { connection_id, ending, reply });
    }

    pub fn acks(&mut self, conn: u64, consumer: u32, seq: u64) {
        assert_eq!(self.w.handle_ack(ack(conn, ConsumerId(consumer), seq)), 1);
    }

    pub fn nacks(&mut self, conn: u64, consumer: u32, seq: u64) {
        let AckCmd { consumer_id, conn_id, entries, room } = ack(conn, ConsumerId(consumer), seq);
        let delay_ms = 0;
        self.w.handle_nack(NackCmd { consumer_id, conn_id, entries, delay_ms, room });
    }

    /// Twice: during the first one news of a place may still be on its way.
    pub fn sweep(&mut self) {
        (0..2).for_each(|_| self.w.sweep_memory());
    }

    pub async fn turn(&mut self) -> Next {
        self.w.tell_drain();
        self.drain.parts.gate.lock();
        let next = self.drain.turn().await;
        self.w.drain_notifications();
        next
    }

    pub fn looks(&self) -> u32 {
        self.watch.looks.swap(0, Ordering::Relaxed)
    }
}

/// The filters of who wants one subject.
pub fn only(subject: &str) -> Vec<Vec<u8>> {
    vec![subject.as_bytes().to_vec()]
}

pub fn got(rx: &mut Receiver<Bytes>) -> Vec<u64> {
    let frames = std::iter::from_fn(|| rx.try_recv().ok());
    let seqs = |f: Bytes| -> Vec<u64> {
        let view = RepBatchView::new(&f[ENVELOPE_SIZE..]);
        view.entries().map(|e| e.seq).collect()
    };
    frames.flat_map(seqs).collect()
}
