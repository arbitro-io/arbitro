use super::*;
use crate::common::session::AckRoom;
use crate::config::Config;
use crate::shard::drain::{DrainConfig, DrainParts};
use crate::shard::drain_events::{DrainEvent, DrainEventConsumer, DrainEventRing};
use crate::shard::ledger::Reader;
use crate::shard::place::{filters, Addressee};
use crate::shard::shared::{DrainNotification, NotifyRing};
use arbitro_engine_v2::catalog::{ConsumerConfig, StreamConfig, SubscriptionConfig};
use arbitro_engine_v2::command::{AckEntry, DeliveredEntry};
use arbitro_store::{EntryRef, MemoryStore, Store};
use smallvec::smallvec;
use tokio::sync::{oneshot, Semaphore};

const STREAM: StreamId = StreamId(1);
const CONSUMER: ConsumerId = ConsumerId(1);
const HOLDER: u64 = 7;
const SUBJECT: u32 = 0xABCD;

/// Both halves of a shard, over `store`.
pub(in crate::shard) fn test_shard(
    store: Box<dyn Store>,
    config: DrainConfig,
) -> (CommandWorker, DrainParts) {
    let (events, heard) = DrainEventRing::new();
    let (mut said, notices, _) = NotifyRing::new(1);
    let mut worker = CommandWorker::new(CommandParts {
        engine: ArbitroEngine::new(),
        counters: Arc::new(SharedCounters::new()),
        snapshot: Arc::new(SnapshotSwap::new(DrainSnapshot::empty())),
        store: Arc::new(parking_lot::Mutex::new(store)),
        gate: Arc::new(Gate::new()),
        registry: ConnectionRegistry::new(&Config::default()),
        names: Arc::new(NameRegistry::new()),
        commands: mpsc::channel(4).1,
        notices,
        events,
        running: Arc::new(AtomicBool::new(true)),
        idempotency: crate::shard::idempotency::new_shared_idempotency(),
        clock: SharedClock::new(),
        data_path: None,
        fsync_policy: Config::default().fsync_policy,
    });
    worker.replay_mode = false;
    let drain = DrainParts {
        shard_id: 0,
        counters: Arc::clone(&worker.counters),
        snapshot: Arc::clone(&worker.snapshot),
        store: Arc::clone(&worker.store),
        gate: Arc::clone(&worker.gate),
        names: Arc::clone(&worker.names),
        config,
        running: Arc::clone(&worker.running),
        notices: said.pop().expect("one producer"),
        events: heard,
        clock: worker.clock.clone(),
    };
    (worker, drain)
}

/// A worker on its own, and the end of the ring its drain would read.
pub(in crate::shard) fn test_worker() -> (CommandWorker, DrainEventConsumer) {
    let config = DrainConfig {
        max_feed: 1024,
        stall_evict_ms: 0,
    };
    let (worker, drain) = test_shard(Box::new(MemoryStore::new()), config);
    (worker, drain.events)
}

fn append(w: &CommandWorker) -> u64 {
    let entry = EntryRef {
        stream_id: STREAM.raw(),
        subject: b"s.a",
        payload: b"p",
        flags: 0,
        deliver_at_ms: 0,
    };
    w.store.lock().append(entry, 0).expect("append")
}

/// Consumer 1 with one subscription (connection 7, client sub id 1) that was
/// given the only message there is.
struct Held {
    w: CommandWorker,
    drain: DrainEventConsumer,
    binding: BindingId,
    place: PlaceId,
    seq: u64,
}

impl Held {
    fn new(ack_wait_ms: u32) -> Self {
        let (mut w, drain) = test_worker();
        let seq = append(&w);
        let binding = subscribed(&mut w.engine, ack_wait_ms);
        let reader = Reader {
            addressee: Addressee::Consumer(CONSUMER),
            filters: filters(vec![]),
            acks: true,
            origin: 1,
            end: seq + 1,
        };
        let place = w.ledger.join(binding, reader);
        let mut held = Self { w, drain, binding, place, seq };
        held.give(binding, 1);
        assert_eq!(held.said(), []);
        held
    }

    /// What the drain does and says when it gives the message to `binding`.
    fn give(&mut self, binding: BindingId, round: u32) {
        self.w.counters.inc_inflight(CONSUMER.0, 0);
        self.w.handle_notification(DrainNotification::Delivered {
            binding_id: binding,
            consumer_id: CONSUMER,
            queue_id: QueueId(0),
            place: self.place,
            entries: smallvec![DeliveredEntry {
                seq: self.seq,
                subject_hash: SUBJECT,
                round,
            }],
        });
    }

    fn entry(&self, seq: u64) -> AckEntry {
        AckEntry {
            stream_id: STREAM,
            seq,
            sub_id: 1,
        }
    }

    fn nack(&mut self, seqs: impl Iterator<Item = u64>, delay_ms: u32) {
        let entries = seqs.map(|seq| self.entry(seq)).collect();
        self.w.handle_nack(NackCmd {
            consumer_id: CONSUMER,
            conn_id: HOLDER,
            entries,
            delay_ms,
            room: room(),
        });
    }

    /// Everything the drain was told since the last call.
    fn said(&mut self) -> Vec<DrainEvent> {
        std::iter::from_fn(|| self.drain.try_recv().ok()).collect()
    }

    fn given_again(&self) -> [DrainEvent; 2] {
        let (place, seq) = (self.place, self.seq);
        [CREDIT, DrainEvent::Owed { place, seq }]
    }

    fn in_flight(&self) -> (u32, usize) {
        let mirrored = self.w.counters.consumer_inflight(CONSUMER.0);
        (mirrored, self.w.engine.consumer_inflight(CONSUMER) as usize)
    }
}

const CREDIT: DrainEvent = DrainEvent::Credit {
    consumer_id: CONSUMER,
    subject_hash: SUBJECT,
};

fn subscribed(e: &mut ArbitroEngine, ack_wait_ms: u32) -> BindingId {
    let stream = StreamConfig {
        id: STREAM,
        name: b"s".to_vec(),
    };
    e.create_stream(stream).unwrap();
    e.create_consumer(ConsumerConfig {
        id: CONSUMER,
        queue_id: QueueId(0),
        stream_id: STREAM,
        durable: true,
        ack_policy: AckPolicy::Explicit,
        max_inflight: 10,
        ack_wait_ms,
        max_nack: 5,
        filter: Box::default(),
    })
    .unwrap();
    e.create_subscription(SubscriptionConfig {
        id: SubscriptionId(1),
        external_id: 1,
        stream_id: STREAM,
        consumer_id: CONSUMER,
        filters: vec![],
    })
    .unwrap();
    e.open_connection(ConnectionId(HOLDER), NodeId(1));
    e.subscribe(ConnectionId(HOLDER), SubscriptionId(1)).0.unwrap()
}

fn ack_term(w: &mut CommandWorker, conn_id: u64, seq: u64) {
    w.handle_ack_term(ack(conn_id, CONSUMER, seq));
}

pub(in crate::shard) fn ack(conn_id: u64, consumer_id: ConsumerId, seq: u64) -> AckCmd {
    AckCmd {
        consumer_id,
        conn_id,
        entries: smallvec![AckEntry {
            stream_id: STREAM,
            seq,
            sub_id: 0,
        }],
        room: room(),
    }
}

fn room() -> AckRoom {
    Arc::new(Semaphore::new(1)).try_acquire_owned().unwrap()
}

/// AUDIT N-3. The seq is of the whole shard: any client could name any.
#[test]
fn only_who_holds_a_message_can_terminate_it() {
    let mut h = Held::new(0);
    ack_term(&mut h.w, 99, h.seq);
    assert_eq!((h.said(), h.in_flight()), (vec![], (1, 1)));
    let other = append(&h.w);
    ack_term(&mut h.w, HOLDER, other);
    assert!(h.w.store.lock().tombstone_at(other), "it was not deleted yet");
    ack_term(&mut h.w, HOLDER, h.seq);
    assert_eq!((h.said(), h.in_flight()), (vec![CREDIT], (0, 0)));
    assert!(!h.w.store.lock().tombstone_at(h.seq), "it was deleted already");
}

/// AUDIT N-5. A client could park a timer for any seq it named.
#[test]
fn a_nack_does_nothing_for_what_is_not_in_flight() {
    let mut h = Held::new(0);
    h.nack(h.seq + 1..h.seq + 1001, 60_000);
    h.nack(std::iter::once(h.seq + 1), 0);
    assert_eq!((h.w.wheel.len(), h.said()), (0, vec![]));

    h.nack(std::iter::once(h.seq), 60_000);
    assert_eq!((h.w.wheel.len(), h.in_flight()), (1, (0, 0)));
    assert_eq!(h.said(), [CREDIT], "the message itself comes later");
}

#[test]
fn a_nacked_message_is_owed_again_and_an_acked_one_is_not() {
    let mut h = Held::new(0);
    h.nack(std::iter::once(h.seq), 0);
    assert_eq!(h.said(), h.given_again());
    h.give(h.binding, 2);
    assert_eq!(h.w.handle_ack(ack(HOLDER, CONSUMER, h.seq)), 1);
    assert_eq!(h.said(), [CREDIT]);
    assert_eq!(h.w.ledger.cursor(Addressee::Consumer(CONSUMER)), h.seq);
}

/// The subscription can go while the news of what it was given is on its way.
/// The drain counted it, and nobody is left to ack it.
#[test]
fn what_a_gone_subscription_was_given_is_given_again() {
    let mut h = Held::new(5_000);
    h.nack(std::iter::once(h.seq), 0);
    h.said();
    let timers = h.w.wheel.len();
    h.give(BindingId(99), 2);
    assert_eq!(h.in_flight(), (0, 0));
    assert_eq!(h.said(), h.given_again());
    assert_eq!(h.w.wheel.len(), timers, "there is no ack to wait for");
}

/// The clock of the first giving must not end the second one.
#[test]
fn an_ack_deadline_is_of_one_giving_only() {
    let mut h = Held::new(5_000);
    h.nack(std::iter::once(h.seq), 0);
    h.said();
    h.give(h.binding, 2);
    h.w.ack_wait_over(h.binding, h.seq, 1);
    assert_eq!((h.said(), h.in_flight()), (vec![], (1, 1)));
    h.w.ack_wait_over(h.binding, h.seq, 2);
    assert_eq!(h.in_flight(), (0, 0));
    assert_eq!(h.said(), h.given_again());
}

/// The first id a shard ever sees, long after the broker started.
#[test]
fn a_message_id_is_remembered_for_its_window_and_not_the_uptime() {
    use crate::shard::idempotency::idempotency_for_stream;
    let (mut w, _drain) = test_worker();
    w.epoch = Instant::now() - std::time::Duration::from_secs(600);
    let [fresh, old] = [STREAM, StreamId(2)].map(|s| idempotency_for_stream(&w.idempotency, s));
    let now_ms = w.clock.now_ms();
    let publish = |at| fresh.lock().record_all(STREAM, &[b"order-1"], 60_000, at);
    assert!(publish(now_ms - 1).is_ok());
    let long_ago = now_ms - 62_000;
    old.lock().record_all(StreamId(2), &[b"order-1"], 60_000, long_ago).unwrap();
    w.run_due();
    assert!(publish(now_ms).is_err(), "a retry was taken for a new message");
    assert!(old.lock().is_empty(), "nobody publishes there any more");
}

/// Audit #10. The next consumer gets the id.
#[test]
fn a_deleted_consumer_leaves_nothing_under_its_id() {
    let mut h = Held::new(0);
    h.nack(std::iter::once(h.seq), 0);
    h.said();
    h.w.nack_counts.insert((ConsumerId(9), h.seq), 1);
    assert_eq!(h.w.nack_counts.len(), 2);
    h.w.handle_pause_consumer(PauseConsumerCmd {
        consumer_id: CONSUMER,
        reply: oneshot::channel().0,
    });
    h.w.handle_delete_consumer(DeleteConsumerCmd {
        consumer_id: CONSUMER,
        reply: oneshot::channel().0,
    });
    assert!(h.w.nack_counts.keys().eq([&(ConsumerId(9), h.seq)]));
    assert!(!h.w.counters.is_paused(CONSUMER.0));
    assert!(h.w.ledger.defs().is_empty());
    let consumer_id = CONSUMER;
    assert_eq!(h.said(), [DrainEvent::ConsumerRemoved { consumer_id }]);
}
