//! Names on the wire, small numbers inside.
//!
//! The engine and the counters of a shard index their tables by `StreamId`,
//! `ConsumerId` and `QueueId`, so these have to be small and dense. What comes
//! in is not: a stream is named by the 32-bit hash of its name, which the
//! client computes, a consumer by its stream and name, a queue by its stream
//! and group. The registry translates, hands out the ids and recycles them.
//!
//! Publishers and ackers ask on every message. What they need is in a
//! `HotSnapshot`, read without a lock and replaced as a whole by every
//! change. Everything else is behind one mutex.

mod consumers;
mod queues;
mod streams;
mod subscriptions;
#[cfg(test)]
mod tests;

use std::collections::HashMap;
use std::sync::Arc;

use arbitro_engine_v2::types::{ConsumerId, QueueId, StreamId, SubscriptionId};
// No poisoning: one panic under the lock must not leave every later call
// panicking.
use parking_lot::Mutex;

pub use self::subscriptions::SubscriptionRefused;
use crate::id_pool::{IdPool, PoolSnapshot};
use crate::progress::Progress;

type Map<K, V> = HashMap<K, V, foldhash::fast::FixedState>;

#[derive(Debug, Default)]
pub struct NameRegistry {
    inner: Mutex<Inner>,
    hot: arc_swap::ArcSwap<HotSnapshot>,
}

/// How much a stream may hold. 0 = as much as it wants.
#[derive(Debug, Clone, Copy, Default)]
pub struct StreamQuota {
    pub max_msgs: u64,
    pub max_bytes: u64,
    /// `DiscardPolicy` of the wire: 0 = the oldest go, 1 = a publish is refused.
    pub discard: u8,
}

impl StreamQuota {
    #[inline]
    pub fn is_limited(&self) -> bool {
        self.max_msgs > 0 || self.max_bytes > 0
    }
}

/// Everything a publish must know about its stream.
#[derive(Debug, Clone, Copy)]
pub struct PublishRules {
    pub stream: StreamId,
    /// 0 = the stream does not deduplicate.
    pub window_ms: u32,
    pub quota: StreamQuota,
}

/// Copied whole on every change of it.
#[derive(Debug, Clone, Default)]
struct HotSnapshot {
    streams_by_wire: Map<u32, StreamId>,
    /// By `StreamId`. 0 = no stream.
    wire_ids: Vec<u32>,
    /// By `StreamId`. 0 = no dedup.
    windows_ms: Vec<u32>,
    /// By `StreamId`. 0 and 1 = no replication.
    replicas: Vec<u8>,
    /// By `StreamId`.
    quotas: Vec<StreamQuota>,
    /// By `ConsumerId`: an ack does not say its stream.
    consumer_streams: Vec<Option<StreamId>>,
}

#[derive(Debug)]
struct Inner {
    /// What is in the snapshot, or will be once the lock is released.
    hot: HotSnapshot,
    /// By wire id. Another name with the same hash is told by it.
    stream_names: Map<u32, Vec<u8>>,
    /// By `StreamId`. Only here are the streams of all shards together, so only
    /// here can overlapping ones be refused.
    stream_filters: Vec<Vec<u8>>,
    stream_pool: IdPool,

    consumers_by_name: Map<(StreamId, Vec<u8>), ConsumerId>,
    /// By `ConsumerId`.
    consumer_filters: Vec<Vec<u8>>,
    /// A Subscribe does not say the group.
    consumer_queues: Map<ConsumerId, QueueId>,
    /// The deliver policy of the wire and its `start_seq`.
    consumer_deliver: Map<ConsumerId, (u8, u64)>,
    /// How far each consumer got. That of a group is with one of its members.
    consumer_progress: Map<ConsumerId, Progress>,
    consumer_pool: IdPool,

    queues_by_group: Map<(StreamId, Vec<u8>), QueueId>,
    next_queue: u32,
    /// One for each consumer of the queue and each create on its way.
    queue_refs: Map<QueueId, u32>,
    free_queues: Vec<u32>,

    /// By connection and the id its client gave: every client counts from 1.
    subscriptions: Map<(u64, u32), (SubscriptionId, ConsumerId)>,
    next_subscription: u32,
    subscription_counts: Map<u64, u32>,
    /// 0 = as many as it wants.
    max_subscriptions_per_conn: u32,
}

impl Default for Inner {
    fn default() -> Self {
        let mut consumer_pool = IdPool::new(NameRegistry::MAX_SLOT_COUNT);
        // 0 is "no consumer" on the wire.
        let _ = consumer_pool.alloc();
        Self {
            hot: HotSnapshot::default(),
            stream_names: Map::default(),
            stream_filters: Vec::new(),
            stream_pool: IdPool::new(NameRegistry::MAX_SLOT_COUNT),
            consumers_by_name: Map::default(),
            consumer_filters: Vec::new(),
            consumer_queues: Map::default(),
            consumer_deliver: Map::default(),
            consumer_progress: Map::default(),
            consumer_pool,
            queues_by_group: Map::default(),
            // 0 is "no queue".
            next_queue: 1,
            queue_refs: Map::default(),
            free_queues: Vec::new(),
            subscriptions: Map::default(),
            next_subscription: 1,
            subscription_counts: Map::default(),
            max_subscriptions_per_conn: 0,
        }
    }
}

/// The place of `id` in a dense table, which grows to hold it.
fn slot<T: Clone + Default>(table: &mut Vec<T>, id: u32) -> &mut T {
    let i = id as usize;
    if i >= table.len() {
        table.resize(i + 1, T::default());
    }
    &mut table[i]
}

impl NameRegistry {
    /// The longest dedup window. `shard::idempotency::MAX_WINDOW_MS` of the
    /// server is the same: this crate knows nothing of it.
    pub const MAX_IDEMPOTENCY_WINDOW_MS: u32 = 5 * 60 * 1000;

    /// Most streams, consumers and queues, each. The counters of a shard have
    /// this many places, `shard::shared::SLOT_COUNT`, and panic past them.
    pub const MAX_SLOT_COUNT: u32 = 4096;

    pub fn new() -> Self {
        Self::default()
    }

    /// Change something publishers or ackers see.
    fn with_inner_swap<R>(&self, change: impl FnOnce(&mut Inner) -> R) -> R {
        let mut g = self.inner.lock();
        let out = change(&mut g);
        self.hot.store(Arc::new(g.hot.clone()));
        out
    }

    /// The ids of the streams and those of the consumers: which are in use,
    /// and which one the next will get.
    pub fn id_pools(&self) -> (PoolSnapshot, PoolSnapshot) {
        let g = self.inner.lock();
        (g.stream_pool.snapshot(), g.consumer_pool.snapshot())
    }
}
