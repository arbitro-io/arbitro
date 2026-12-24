//! The drain together with the command worker, one turn at a time.

use std::sync::atomic::{AtomicU32, AtomicU64};

use arbitro_engine_v2::catalog::{ConsumerConfig, StreamConfig, SubscriptionConfig};
use arbitro_engine_v2::types::*;
use arbitro_proto::wire::delivery::RepBatchView;
use arbitro_proto::wire::envelope::ENVELOPE_SIZE;
use arbitro_store::*;
use bytes::Bytes;
use tokio::sync::mpsc::{channel, Receiver};

use super::*;
use crate::shard::place::filters;
use crate::shard::subscriptions::Asked;
use crate::shard::worker::tests::{ack, test_shard};
use crate::shard::worker::CommandWorker;

const STREAM: StreamId = StreamId(1);

/// Counts who comes looking and what they read, and cannot read one message
/// when told so.
#[derive(Clone, Default)]
struct Watch {
    looks: Arc<AtomicU32>,
    reads: Arc<AtomicU64>,
    broken: Arc<AtomicU64>,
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

struct Shard {
    w: CommandWorker,
    drain: DrainWorker,
    watch: Watch,
    subscriptions: u32,
}

impl Shard {
    fn new(stall_evict_ms: u64) -> Self {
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

    fn consumer(&mut self, id: u32, max_inflight: u32, ack_policy: AckPolicy) {
        self.consumer_in(QueueId(0), id, max_inflight, ack_policy);
    }

    fn consumer_in(&mut self, queue_id: QueueId, id: u32, max_inflight: u32, ack_policy: AckPolicy) {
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
    fn subscribe(&mut self, conn: u64, consumer: u32, room: usize) -> Receiver<Bytes> {
        self.subscribe_to(vec![], conn, consumer, room)
    }

    fn subscribe_to(
        &mut self,
        of: Vec<Vec<u8>>,
        conn: u64,
        consumer: u32,
        room: usize,
    ) -> Receiver<Bytes> {
        self.subscriptions += 1;
        let (connection_id, consumer_id) = (ConnectionId(conn), ConsumerId(consumer));
        let subscription_id = SubscriptionId(self.subscriptions);
        self.w.engine.open_connection(connection_id, NodeId(1));
        let config = SubscriptionConfig {
            id: subscription_id,
            external_id: 1,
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
        let (tx, rx) = channel(room);
        assert!(self.w.attach(asked, tx));
        rx
    }

    fn publish(&self, count: usize) {
        self.publish_to(STREAM, b"s.a", count);
    }

    fn publish_to(&self, stream: StreamId, subject: &[u8], count: usize) {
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

    async fn turn(&mut self) -> Next {
        self.w.tell_drain();
        self.drain.parts.gate.lock();
        let next = self.drain.turn().await;
        self.w.drain_notifications();
        next
    }

    fn looks(&self) -> u32 {
        self.watch.looks.swap(0, Ordering::Relaxed)
    }
}

fn got(rx: &mut Receiver<Bytes>) -> Vec<u64> {
    let frames = std::iter::from_fn(|| rx.try_recv().ok());
    let seqs = |f: Bytes| -> Vec<u64> {
        let view = RepBatchView::new(&f[ENVELOPE_SIZE..]);
        view.entries().map(|e| e.seq).collect()
    };
    frames.flat_map(seqs).collect()
}

#[tokio::test]
async fn a_connection_that_is_gone_leaves_its_messages_to_the_next() {
    let mut s = Shard::new(0);
    s.consumer(1, 10, AckPolicy::Explicit);
    drop(s.subscribe(1, 1, 8));
    s.publish(3);
    s.turn().await;
    assert!(s.w.bindings.is_empty(), "the command worker was told");
    let mut next = s.subscribe(2, 1, 8);
    s.turn().await;
    assert_eq!(got(&mut next), [1, 2, 3]);
}

/// ROB-23.
#[tokio::test]
async fn a_writer_that_takes_nothing_is_given_up_and_a_slow_one_is_not() {
    let mut s = Shard::new(60);
    s.consumer(1, 10, AckPolicy::Explicit);
    s.consumer(2, 10, AckPolicy::Explicit);
    let (stuck, mut slow) = (s.subscribe(1, 1, 1), s.subscribe(2, 2, 1));
    let mut seqs = Vec::new();
    for _ in 0..4 {
        s.publish(1);
        s.turn().await;
        s.publish(1);
        assert_eq!(s.turn().await, Next::Soon, "both are full");
        seqs.extend(got(&mut slow));
        s.turn().await;
        seqs.extend(got(&mut slow));
        let stays = s.w.bindings.iter().map(|b| b.consumer_id.0);
        if stays.eq([2]) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(35)).await;
    }
    let left: Vec<_> = s.w.bindings.iter().map(|b| b.consumer_id.0).collect();
    assert_eq!(left, [2]);
    assert!(seqs.iter().copied().eq(1..=seqs.len() as u64), "{seqs:?}");
    assert_eq!(stuck.len(), 1);
}

#[tokio::test]
async fn a_full_writer_is_in_nobody_elses_way() {
    let mut s = Shard::new(0);
    s.consumer(1, 10, AckPolicy::Explicit);
    s.consumer(2, 10, AckPolicy::Explicit);
    let (mut full, mut open) = (s.subscribe(1, 1, 1), s.subscribe(2, 2, 8));
    s.publish(1);
    s.turn().await;
    s.publish(4);
    assert_eq!(s.turn().await, Next::Soon);
    assert_eq!(got(&mut open), [1, 2, 3, 4, 5]);
    assert_eq!(got(&mut full), [1]);
    assert_eq!(s.turn().await, Next::Parked);
    assert_eq!(got(&mut full), [2, 3, 4, 5]);
}

#[tokio::test]
async fn a_message_that_cannot_be_read_is_not_stepped_over() {
    let mut s = Shard::new(0);
    s.consumer(1, 10, AckPolicy::Explicit);
    let mut rx = s.subscribe(1, 1, 8);
    s.publish(4);
    s.watch.broken.store(3, Ordering::Relaxed);
    assert_eq!(s.turn().await, Next::Soon);
    assert_eq!(got(&mut rx), [1, 2]);
    s.watch.broken.store(0, Ordering::Relaxed);
    s.turn().await;
    assert_eq!(got(&mut rx), [3, 4]);
}

/// Every publish wakes the drain, and wants the store for the next one.
#[tokio::test]
async fn the_store_is_left_alone_when_nobody_can_take_anything() {
    let mut s = Shard::new(0);
    s.consumer(1, 2, AckPolicy::Explicit);
    s.publish(5);
    s.turn().await;
    assert_eq!(s.looks(), 0, "nobody is subscribed");
    let mut rx = s.subscribe(1, 1, 8);
    s.looks();
    s.turn().await;
    assert_eq!(got(&mut rx), [1, 2]);
    assert_eq!(s.looks(), 1);
    s.publish(5);
    assert_eq!(s.turn().await, Next::Parked);
    assert_eq!(s.looks(), 0, "its window is full");
}

/// With thousands of subscriptions behind, reading on for each of them was all
/// the shard did.
#[tokio::test]
async fn whoever_finds_the_window_used_up_reads_nothing() {
    let mut s = Shard::new(0);
    s.consumer_in(QueueId(1), 1, 1, AckPolicy::Explicit);
    let subject = |n: u32| format!("s.{n}").into_bytes();
    let mut members: Vec<_> =
        (0..10).map(|n| s.subscribe_to(vec![subject(n)], 1, 1, 100)).collect();
    (0..10).for_each(|n| s.publish_to(STREAM, &subject(n), 1));
    s.publish(90);
    let mut given = Vec::new();
    for round in 0..10 {
        while s.turn().await == Next::Again {}
        // Who is given one reads on to the end, once.
        let reads = s.watch.reads.swap(0, Ordering::Relaxed);
        assert!(reads <= 100, "{reads} for one message");
        given.extend(members.iter_mut().flat_map(got));
        assert_eq!(given.len(), round + 1, "{given:?}");
        assert!(s.w.handle_ack(ack(1, ConsumerId(1), given[round])));
    }
    given.sort_unstable();
    assert_eq!(given, (1..=10).collect::<Vec<_>>());
}

#[tokio::test]
async fn a_full_window_does_not_hold_up_a_subscription_without_acks() {
    let mut s = Shard::new(0);
    s.consumer(1, 1, AckPolicy::Explicit);
    s.consumer(2, 1, AckPolicy::None);
    let (mut acks, mut forgets) = (s.subscribe(1, 1, 8), s.subscribe(2, 2, 8));
    s.publish(100);
    s.turn().await;
    assert_eq!(got(&mut acks), [1]);
    assert_eq!(got(&mut forgets), (1..=100).collect::<Vec<_>>());
}

/// The seqs of a shard are those of all its streams. Between two calls of a
/// service there is a reply, and by its seq one instance got every call.
#[tokio::test]
async fn a_group_takes_turns_whatever_is_stored_in_between() {
    let mut s = Shard::new(0);
    s.consumer_in(QueueId(1), 1, 100, AckPolicy::Explicit);
    s.consumer_in(QueueId(2), 2, 100, AckPolicy::Explicit);
    let mut members = [(1, 1), (2, 1), (3, 2), (4, 2), (5, 2)]
        .map(|(conn, consumer)| s.subscribe(conn, consumer, 8));
    for between in [0, 1, 2, 3, 5, 1] {
        s.publish(1);
        s.publish_to(StreamId(2), b"s.a", between);
        s.turn().await;
    }
    assert_eq!(members.each_mut().map(|m| got(m).len()), [3, 3, 2, 2, 2]);
}

#[tokio::test]
async fn the_share_of_a_full_member_goes_to_all_others() {
    let mut s = Shard::new(0);
    s.consumer_in(QueueId(1), 1, 100, AckPolicy::Explicit);
    let mut members = [(1, 1), (2, 8), (3, 8)].map(|(conn, room)| s.subscribe(conn, 1, room));
    for _ in 0..9 {
        s.publish(1);
        s.turn().await;
    }
    assert_eq!(members.each_mut().map(|m| got(m).len()), [1, 4, 4]);
}

/// The last work and the shutdown come together: the one must not clear the
/// signal of the other.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shutdown_is_not_lost_on_a_drain_that_is_waking_up() {
    for i in 0..4_000 {
        let config = DrainConfig {
            max_feed: 1024,
            stall_evict_ms: 0,
        };
        let (_w, parts) = test_shard(Box::new(MemoryStore::new()), config);
        let (gate, running) = (Arc::clone(&parts.gate), Arc::clone(&parts.running));
        let drain = tokio::spawn(DrainWorker::new(parts).run());
        gate.release();
        (0..i % 400).for_each(|_| std::hint::spin_loop());
        running.store(false, Ordering::Relaxed);
        gate.release();
        let ended = tokio::time::timeout(Duration::from_secs(5), drain).await;
        assert!(ended.is_ok(), "round {i}: asleep for ever");
    }
}
