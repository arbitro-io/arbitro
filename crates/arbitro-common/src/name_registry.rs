//! NameRegistry — server-side translation between client wire identifiers
//! and small sequential engine IDs.
//!
//! ## Why this exists
//!
//! The engine catalog (`arbitro-engine/src/catalog/mod.rs`) stores per-stream
//! match tables in a `Vec<Option<MatchTable>>` indexed directly by
//! `stream_id.0 as usize`, and the engine's edge storage
//! (`arbitro-engine/src/edge/storage.rs`) stores per-consumer deques in a
//! `Vec<VecDeque<...>>` indexed by `consumer_id.0 as usize`. Both grow on
//! insert via `resize_with(idx + N, ...)`.
//!
//! That means **`StreamId` and `ConsumerId` values are interpreted as
//! physical Vec indices**. They MUST be small. Hashing a name with
//! `wire_hash_32` produces values up to ~4_000_000_000, which would resize the
//! catalog Vec to that length and instantly OOM (~300 GB on a 64-bit host).
//! The engine is frozen and cannot be changed, so the constraint lives here
//! on the server side.
//!
//! `SubscriptionId` is HashMap-keyed inside the engine, so it is safe to
//! hash and is NOT handled by this registry.
//!
//! `QueueId` is also HashMap-keyed in the engine catalog, **but** it must
//! be **content-addressed** by `(stream, group)` so that two consumers
//! created with the same group share a single ready ring (queue groups,
//! `DeliverMode::Queue` round-robin). The original code derived this id
//! with `wire_hash_32(group)`, which collides with the StreamId/ConsumerId
//! Vec-index constraint when the engine ever indexes by `QueueId.0`. The
//! registry therefore allocates **deterministic small ints** keyed by the
//! `(seq_stream, group_bytes)` tuple — same group → same id, but small.
//!
//! ## Wire convention
//!
//! Stream IDs are computed **client-side** as `wire_hash_32(name)` and shipped
//! as the `u32` wire stream_id on every frame (the server does not own this
//! value). The registry therefore maintains a `wire_id → seq_id` translation
//! table populated at `CreateStream` time so dispatch can convert wire IDs
//! to small-int engine IDs at the boundary.
//!
//! Consumer IDs are different — the client never computes them; the server
//! returns one in the `CreateConsumer` reply and the client just echoes it
//! on subsequent frames. The registry therefore tracks consumers by **name**
//! (for idempotent re-creates and recovery) and hands out sequential
//! `ConsumerId`s directly.
//!
//! ## Hot-path lock-free reads (F1 / S1)
//!
//! The publish hot path needs `stream_seq(wire_id)` AND
//! `stream_idempotency_window_ms(seq)` on *every* publish. The ack hot
//! path needs `consumer_stream(consumer_id)` on every ack. Under
//! 64-conn × 100 k msg/s, hitting a global `Mutex` for every read
//! serialises every publish/ack across every other publish/ack on
//! the broker.
//!
//! Refactor: split the registry into two parts.
//!
//! - **Read-mostly hot-path lookups** live in `Snapshot`, swapped
//!   atomically via `ArcSwap`. Drains/dispatchers do `load()` →
//!   pointer-bump (~1–2 ns), no contention. The snapshot is rebuilt
//!   only on cold admin events (create/delete stream or consumer).
//! - **Sparse / less-hot maps** (`consumers_by_name`, `consumer_queue`,
//!   `consumer_deliver`, `queues_by_key`) stay behind a single
//!   `Mutex<Inner>`. Admin paths take it; the hot path doesn't.
//!
//! Public method signatures are unchanged.

use std::collections::HashMap;
use std::sync::Arc;
// parking_lot: no poisoning — one panic under the lock must not leave every
// later registry call panicking.
use parking_lot::Mutex;

use arbitro_engine_v2::types::{ConsumerId, QueueId, StreamId, SubscriptionId};

use crate::id_pool::{IdPool, PoolSnapshot};
use crate::progress::{advance, Done, Progress, Slice};

/// Shared wire-id → engine-id registry.
#[derive(Debug)]
pub struct NameRegistry {
    /// Cold/admin path — sparse maps, allocation counters.
    inner: Mutex<Inner>,
    /// Hot path — read-mostly dense snapshots. Replaced on admin events.
    hot: arc_swap::ArcSwap<HotSnapshot>,
}

impl Default for NameRegistry {
    fn default() -> Self {
        Self {
            inner: Mutex::new(Inner::new()),
            hot: arc_swap::ArcSwap::from_pointee(HotSnapshot::default()),
        }
    }
}

/// Per-stream quota limits for the publish hot-path pre-check.
/// Indexed by `StreamId.0`. A `max_msgs == 0` or `max_bytes == 0`
/// means no limit for that dimension.
#[derive(Debug, Clone, Copy, Default)]
pub struct StreamQuota {
    pub max_msgs: u64,
    pub max_bytes: u64,
    /// Discard policy: 0 = Old (FIFO eviction), 1 = New (reject publish).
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

/// Hot-path lookups. Lives behind `ArcSwap` — readers do a single
/// pointer-bump load.
#[derive(Debug, Default)]
struct HotSnapshot {
    /// Forward translation: wire stream_id → small sequential `StreamId`.
    /// Sparse key → foldhash.
    streams_by_wire: HashMap<u32, StreamId, foldhash::fast::FixedState>,
    /// Reverse translation: engine seq → wire stream_id. Indexed by
    /// `StreamId.0`; gaps stay as `0`.
    streams_seq_to_wire: Vec<u32>,
    /// Per-stream idempotency window in milliseconds — fast-bail check
    /// for the publish hot path. Indexed by `StreamId.0`. A value of `0`
    /// means the stream has dedup disabled.
    streams_idempotency_window_ms: Vec<u32>,
    /// Per-stream replication factor. Indexed by `StreamId.0`.
    /// 1 = no replication (default).
    streams_replicas: Vec<u8>,
    /// Per-consumer stream binding — needed on every ack/nack frame to
    /// recover the stream id (v2 ack body has no stream_id field).
    /// Indexed by `ConsumerId.0`; gaps stay as `u32::MAX` (sentinel).
    consumer_stream: Vec<u32>,
    /// Per-stream quota limits. Indexed by `StreamId.0`.
    stream_quotas: Vec<StreamQuota>,
}

impl HotSnapshot {
    /// Build a fresh snapshot from the authoritative `Inner` state.
    fn rebuild_from(inner: &Inner) -> Self {
        // Clone the small dense vectors directly.
        let streams_by_wire = inner.streams_by_wire.clone();
        let streams_seq_to_wire = inner.streams_seq_to_wire.clone();
        let streams_idempotency_window_ms = inner.streams_idempotency_window_ms.clone();
        let streams_replicas = inner.streams_replicas.clone();
        let consumer_stream = inner.consumer_stream.clone();
        let stream_quotas = inner.stream_quotas.clone();
        Self {
            streams_by_wire,
            streams_seq_to_wire,
            streams_idempotency_window_ms,
            streams_replicas,
            consumer_stream,
            stream_quotas,
        }
    }
}

#[derive(Debug)]
struct Inner {
    /// Forward translation: wire stream_id (`wire_hash_32(name)`, client-computed)
    /// → small sequential engine `StreamId`. Authoritative copy mirrored
    /// into `HotSnapshot` on every admin mutation.
    streams_by_wire: HashMap<u32, StreamId, foldhash::fast::FixedState>,
    /// Reverse translation: engine `StreamId.0` → wire stream_id. Same shape.
    streams_seq_to_wire: Vec<u32>,
    /// Per-stream idempotency window in milliseconds. Indexed by
    /// `StreamId.0`. Authoritative copy.
    streams_idempotency_window_ms: Vec<u32>,
    /// Per-stream replication factor. Indexed by `StreamId.0`.
    /// Authoritative copy. 1 = no replication (default).
    streams_replicas: Vec<u8>,
    /// M7: original stream name stored alongside the wire_id so we can
    /// detect `wire_hash_32` collisions (two distinct names hashing to the
    /// same u32). Keyed by wire_id; bytes match the original CreateStream
    /// `name` field. Authoritative copy; cold path — never read by the
    /// publish hot path.
    streams_name_by_wire: HashMap<u32, Vec<u8>, foldhash::fast::FixedState>,
    /// Per-stream quota limits. Indexed by `StreamId.0`. Authoritative copy;
    /// mirrored to `HotSnapshot.stream_quotas`.
    stream_quotas: Vec<StreamQuota>,
    /// Per-stream subject filter. Indexed by `StreamId.0`. The registry is
    /// the only structure that sees every stream, so it is the only place
    /// the no-overlap rule can be decided. Never read by any hot path.
    stream_filters: Vec<Vec<u8>>,
    /// Per-consumer subject filter, indexed by `ConsumerId.0`. Needed to
    /// compare a new consumer against its siblings on the same stream.
    consumer_filters: Vec<Vec<u8>>,
    /// Slot allocator backing `StreamId.0`. Recycles freed slots (ROB-29)
    /// instead of growing monotonically; bumps a generation on reuse so
    /// stale `(slot, gen)` pairs can be detected via `is_stream_current`.
    stream_pool: IdPool,

    /// Consumers are keyed by `(stream_id, name)` because the wire never
    /// carries a pre-computed consumer id — the server allocates one and
    /// the client echoes it back. Re-creates with the same (stream, name)
    /// pair return the same id. Namespacing by stream prevents two
    /// consumers with identical names on different streams from aliasing
    /// to the same ConsumerId (GAP-6).
    consumers_by_name: HashMap<(StreamId, Vec<u8>), ConsumerId, foldhash::fast::FixedState>,
    /// Per-consumer queue mapping. Populated at create time so that
    /// `dispatch_subscribe` can recover the same queue id without parsing
    /// the (group-less) Subscribe wire body — guarantees that the binding
    /// reads from the same ready ring `ensure_subscription` writes to via
    /// the match table.
    consumer_queue: HashMap<ConsumerId, QueueId, foldhash::fast::FixedState>,
    /// Per-consumer stream binding, indexed by `ConsumerId.0`. Gaps are
    /// `u32::MAX` (sentinel). Authoritative copy; mirrored to
    /// `HotSnapshot.consumer_stream`.
    consumer_stream: Vec<u32>,
    /// Per-consumer deliver policy (0=All, 1=New, 2=ByStartSeq) + start_seq.
    /// Set at CreateConsumer time, consumed at Subscribe time for cursor positioning.
    consumer_deliver: HashMap<ConsumerId, (u8, u64), foldhash::fast::FixedState>,
    /// How far each consumer got. That of a group is with one of its members.
    consumer_progress: HashMap<ConsumerId, Progress, foldhash::fast::FixedState>,
    /// Consumer ids start at 1 so `0` can keep its conventional "unset /
    /// invalid" meaning on the wire (and so client tests can sanity-check
    /// that a real id was returned). The engine indexes its per-consumer
    /// Vec by raw `consumer_id.0`, so wasting slot 0 costs one VecDeque.
    /// Slot 0 is burned at construction time (see `Inner::new`) so the
    /// pool never hands it out.
    ///
    /// Slot allocator backing `ConsumerId.0`. Recycles freed slots
    /// (ROB-29) instead of growing monotonically; bumps a generation on
    /// reuse so stale `(slot, gen)` pairs can be detected via
    /// `is_consumer_current`.
    consumer_pool: IdPool,

    /// Content-addressed queue ids: `(seq_stream, group_bytes) → QueueId`.
    /// Two consumers with the same group on the same stream MUST resolve
    /// to the same queue id (queue-group semantics).
    queues_by_key: HashMap<(StreamId, Vec<u8>), QueueId, foldhash::fast::FixedState>,
    next_queue: u32,
    /// Holders of each queue id: one per live consumer plus one per create in
    /// flight. At zero the id is freed — a group outlives no one.
    queue_refs: HashMap<QueueId, u32, foldhash::fast::FixedState>,
    free_queues: Vec<u32>,

    /// `(connection_id, client subscription id) → engine SubscriptionId`.
    /// Clients number their subscriptions from 1 within their own
    /// connection, so two connections would otherwise both claim `1` and
    /// the second would retire the first's binding. Folding the connection
    /// in here is what makes the id unique broker-wide, and keeps the
    /// client free to count from 1 without coordinating with anyone.
    /// The consumer rides along so an Unsubscribe naming only the consumer
    /// can release its translations.
    subscriptions_by_conn: HashMap<(u64, u32), (SubscriptionId, ConsumerId), foldhash::fast::FixedState>,
    next_subscription: u32,
    /// Live translations per connection, checked against
    /// `max_subscriptions_per_conn` (0 = unlimited).
    subscription_counts: HashMap<u64, u32, foldhash::fast::FixedState>,
    max_subscriptions_per_conn: u32,
}

const CONSUMER_STREAM_UNSET: u32 = u32::MAX;

impl Inner {
    fn new() -> Self {
        // M16: a fresh broker typically lands somewhere between 8 and 64
        // streams + consumers. Pre-allocating a modest capacity avoids
        // 4–6 grow-and-copy reallocations during startup recovery
        // without burning real memory.
        const PREALLOC: usize = 32;
        Self {
            streams_by_wire: HashMap::with_capacity_and_hasher(
                PREALLOC,
                foldhash::fast::FixedState::default(),
            ),
            streams_seq_to_wire: Vec::with_capacity(PREALLOC),
            stream_filters: Vec::with_capacity(PREALLOC),
            consumer_filters: Vec::with_capacity(PREALLOC),
            streams_idempotency_window_ms: Vec::with_capacity(PREALLOC),
            streams_replicas: Vec::with_capacity(PREALLOC),
            streams_name_by_wire: HashMap::with_capacity_and_hasher(
                PREALLOC,
                foldhash::fast::FixedState::default(),
            ),
            stream_quotas: Vec::with_capacity(PREALLOC),
            stream_pool: IdPool::with_capacity(NameRegistry::MAX_SLOT_COUNT, PREALLOC),
            consumers_by_name: HashMap::with_capacity_and_hasher(
                PREALLOC,
                foldhash::fast::FixedState::default(),
            ),
            consumer_queue: HashMap::with_capacity_and_hasher(
                PREALLOC,
                foldhash::fast::FixedState::default(),
            ),
            consumer_stream: Vec::with_capacity(PREALLOC),
            consumer_deliver: HashMap::with_capacity_and_hasher(
                PREALLOC,
                foldhash::fast::FixedState::default(),
            ),
            consumer_pool: {
                // Consumer ids start at 1 (slot 0 reserved as the
                // conventional "unset" wire value). Burn slot 0 up front
                // so `alloc()` never hands it out.
                let mut pool = IdPool::with_capacity(NameRegistry::MAX_SLOT_COUNT, PREALLOC);
                let _ = pool.alloc();
                pool
            },
            consumer_progress: HashMap::with_capacity_and_hasher(
                PREALLOC,
                foldhash::fast::FixedState::default(),
            ),
            queues_by_key: HashMap::with_capacity_and_hasher(
                PREALLOC,
                foldhash::fast::FixedState::default(),
            ),
            next_queue: 1,
            queue_refs: HashMap::with_hasher(foldhash::fast::FixedState::default()),
            free_queues: Vec::new(),
            subscriptions_by_conn: HashMap::with_capacity_and_hasher(
                PREALLOC,
                foldhash::fast::FixedState::default(),
            ),
            next_subscription: 1,
            subscription_counts: HashMap::with_hasher(foldhash::fast::FixedState::default()),
            max_subscriptions_per_conn: 0,
        }
    }

    /// Ids are recycled: nothing may be noted for one that is free.
    fn has_consumer(&self, id: ConsumerId) -> bool {
        let stream = self.consumer_stream.get(id.0 as usize);
        stream.is_some_and(|&s| s != CONSUMER_STREAM_UNSET)
    }
}

impl NameRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    /// Maximum window the broker honours. Matches
    /// `arbitro_server::shard::idempotency::MAX_WINDOW_MS`. Duplicated
    /// here so this crate can clamp without depending on the server.
    pub const MAX_IDEMPOTENCY_WINDOW_MS: u32 = 5 * 60 * 1000;

    /// Maximum number of streams **or** consumers the broker accepts.
    /// Matches `arbitro_server::shard::shared::SLOT_COUNT` — the server's
    /// `SharedCounters` arrays are pre-allocated `Box<[AtomicU32; N]>`
    /// and indexed directly by `consumer_id.0 as usize`. Indexing past
    /// the array panics the shard worker thread (B1 — remote-triggerable
    /// DoS). Allocations beyond this point are rejected at the registry
    /// boundary BEFORE any slot is consumed.
    pub const MAX_SLOT_COUNT: u32 = 4096;

    /// `true` iff a fresh `get_or_create_stream` would succeed today.
    /// Accounts for recycled slots in `stream_pool` (ROB-29), not just
    /// the high-water mark.
    pub fn stream_slots_available(&self) -> bool {
        let g = self.inner.lock();
        g.stream_pool.has_free() || g.stream_pool.slot_count() < Self::MAX_SLOT_COUNT as usize
    }

    /// `true` iff a fresh `get_or_create_consumer` would succeed today.
    /// Accounts for recycled slots in `consumer_pool` (ROB-29).
    pub fn consumer_slots_available(&self) -> bool {
        let g = self.inner.lock();
        g.consumer_pool.has_free() || g.consumer_pool.slot_count() < Self::MAX_SLOT_COUNT as usize
    }

    /// Take the inner mutex, run a mutator, then atomically swap a
    /// fresh `HotSnapshot` into `self.hot`. Centralises the
    /// "admin mutation → snapshot rebuild" invariant.
    #[inline]
    fn with_inner_swap<F, R>(&self, f: F) -> R
    where
        F: FnOnce(&mut Inner) -> R,
    {
        let mut g = self.inner.lock();
        let out = f(&mut g);
        let snap = HotSnapshot::rebuild_from(&g);
        self.hot.store(Arc::new(snap));
        out
    }

    // ── Streams ────────────────────────────────────────────────────────────

    /// Translate or allocate: given the client-computed `wire_id`, return
    /// the corresponding engine `StreamId`. Allocates a fresh sequential id
    /// the first time `wire_id` is seen. The `created` flag is `true` only
    /// on first allocation so callers can distinguish a fresh create from
    /// an idempotent retry.
    pub fn get_or_create_stream(&self, wire_id: u32) -> (StreamId, bool) {
        self.with_inner_swap(|g| {
            if let Some(&id) = g.streams_by_wire.get(&wire_id) {
                return (id, false);
            }
            // B1: refuse to mint a fresh StreamId past MAX_SLOT_COUNT —
            // the engine indexes per-stream arrays directly by `.0 as
            // usize` and panics on OOB. Returning the sentinel
            // `StreamId(u32::MAX)` with `created=false` lets the
            // dispatcher map it to `ErrorCode::StreamFull` (closest
            // existing wire code for "no room") without inventing a new
            // variant or letting the panic escape.
            let Ok((slot, _gen)) = g.stream_pool.alloc() else {
                return (StreamId(u32::MAX), false);
            };
            let id = StreamId(slot);
            g.streams_by_wire.insert(wire_id, id);
            if (id.0 as usize) >= g.streams_seq_to_wire.len() {
                g.streams_seq_to_wire.resize((id.0 as usize) + 1, 0);
            }
            g.streams_seq_to_wire[id.0 as usize] = wire_id;
            if (id.0 as usize) >= g.streams_idempotency_window_ms.len() {
                g.streams_idempotency_window_ms
                    .resize((id.0 as usize) + 1, 0);
            }
            g.streams_idempotency_window_ms[id.0 as usize] = 0;
            if (id.0 as usize) >= g.streams_replicas.len() {
                g.streams_replicas.resize((id.0 as usize) + 1, 1);
            }
            g.streams_replicas[id.0 as usize] = 1;
            (id, true)
        })
    }

    /// M7: collision-detecting variant of `get_or_create_stream`. When the
    /// `wire_id` is already mapped, compares the previously-recorded
    /// `name` to `expected_name`. On mismatch returns
    /// `(StreamId(u32::MAX - 1), false)` so the dispatcher can map it
    /// to `ErrorCode::StreamAlreadyExists`.
    ///
    /// The "name-by-wire" map is populated on **first** allocation; older
    /// streams created via `get_or_create_stream` (no-name variant) have
    /// no entry and are treated as compatible with any name. This keeps
    /// the change backwards compatible with recovery and tests.
    pub fn get_or_create_stream_named(
        &self,
        wire_id: u32,
        expected_name: &[u8],
    ) -> (StreamId, bool) {
        self.with_inner_swap(|g| {
            if let Some(&id) = g.streams_by_wire.get(&wire_id) {
                if let Some(prev) = g.streams_name_by_wire.get(&wire_id) {
                    if prev.as_slice() != expected_name {
                        // arbitro-common has no `tracing` dependency by
                        // design (kept off the hot-path crate's MSRV).
                        // The dispatcher (which DOES depend on tracing)
                        // is responsible for logging on the
                        // STREAM_COLLISION_SENTINEL return path.
                        // STREAM_COLLISION_SENTINEL — distinct from
                        // SLOT_FULL_SENTINEL (`u32::MAX`) so the
                        // dispatcher can pick the right wire code.
                        return (StreamId(u32::MAX - 1), false);
                    }
                }
                return (id, false);
            }
            let Ok((slot, _gen)) = g.stream_pool.alloc() else {
                return (StreamId(u32::MAX), false);
            };
            let id = StreamId(slot);
            g.streams_by_wire.insert(wire_id, id);
            g.streams_name_by_wire
                .insert(wire_id, expected_name.to_vec());
            if (id.0 as usize) >= g.streams_seq_to_wire.len() {
                g.streams_seq_to_wire.resize((id.0 as usize) + 1, 0);
            }
            g.streams_seq_to_wire[id.0 as usize] = wire_id;
            if (id.0 as usize) >= g.streams_idempotency_window_ms.len() {
                g.streams_idempotency_window_ms
                    .resize((id.0 as usize) + 1, 0);
            }
            g.streams_idempotency_window_ms[id.0 as usize] = 0;
            if (id.0 as usize) >= g.streams_replicas.len() {
                g.streams_replicas.resize((id.0 as usize) + 1, 1);
            }
            g.streams_replicas[id.0 as usize] = 1;
            (id, true)
        })
    }

    /// Like [`get_or_create_stream_named`], but `check` first vets the
    /// filter against every slice already claimed by another stream.
    ///
    /// The check runs inside the registry lock, so two concurrent creates
    /// cannot both pass it and leave the broker with overlapping streams.
    /// Re-creating an existing stream skips the check and returns its id —
    /// idempotent, exactly as the unchecked variant.
    pub fn get_or_create_stream_checked<E>(
        &self,
        wire_id: u32,
        expected_name: &[u8],
        filter: &[u8],
        check: impl FnOnce(&[u8], &[&[u8]]) -> Result<(), E>,
        recheck: impl FnOnce(&[u8], &[u8]) -> Result<(), E>,
    ) -> Result<(StreamId, bool), E> {
        self.with_inner_swap(|g| {
            if let Some(&id) = g.streams_by_wire.get(&wire_id) {
                if let Some(prev) = g.streams_name_by_wire.get(&wire_id) {
                    if prev.as_slice() != expected_name {
                        return Ok((StreamId(u32::MAX - 1), false));
                    }
                }
                // S1 — the stream exists; its slice must not move.
                let held = g
                    .stream_filters
                    .get(id.0 as usize)
                    .map(|f| f.as_slice())
                    .unwrap_or(b"");
                recheck(filter, held)?;
                return Ok((id, false));
            }
            let claimed: Vec<&[u8]> = g
                .streams_by_wire
                .values()
                .filter_map(|id| g.stream_filters.get(id.0 as usize))
                .filter(|f| !f.is_empty())
                .map(|f| f.as_slice())
                .collect();
            check(filter, &claimed)?;

            let Ok((slot, _gen)) = g.stream_pool.alloc() else {
                return Ok((StreamId(u32::MAX), false));
            };
            let id = StreamId(slot);
            g.streams_by_wire.insert(wire_id, id);
            g.streams_name_by_wire
                .insert(wire_id, expected_name.to_vec());
            if (id.0 as usize) >= g.streams_seq_to_wire.len() {
                g.streams_seq_to_wire.resize((id.0 as usize) + 1, 0);
            }
            g.streams_seq_to_wire[id.0 as usize] = wire_id;
            if (id.0 as usize) >= g.streams_idempotency_window_ms.len() {
                g.streams_idempotency_window_ms
                    .resize((id.0 as usize) + 1, 0);
            }
            g.streams_idempotency_window_ms[id.0 as usize] = 0;
            if (id.0 as usize) >= g.streams_replicas.len() {
                g.streams_replicas.resize((id.0 as usize) + 1, 1);
            }
            g.streams_replicas[id.0 as usize] = 1;
            if (id.0 as usize) >= g.stream_filters.len() {
                g.stream_filters.resize((id.0 as usize) + 1, Vec::new());
            }
            g.stream_filters[id.0 as usize] = filter.to_vec();
            Ok((id, true))
        })
    }

    /// Restore a stream's claimed slice. Used by log replay, which
    /// re-registers streams through the unchecked constructor — without
    /// this the slice is lost across restart and the admission rules see
    /// an unfiltered stream.
    pub fn set_stream_filter(&self, seq: StreamId, filter: &[u8]) {
        self.with_inner_swap(|g| {
            if (seq.0 as usize) >= g.stream_filters.len() {
                g.stream_filters.resize((seq.0 as usize) + 1, Vec::new());
            }
            g.stream_filters[seq.0 as usize] = filter.to_vec();
        })
    }

    /// Record a consumer's resolved filter.
    pub fn set_consumer_filter(&self, id: ConsumerId, filter: &[u8]) {
        self.with_inner_swap(|g| {
            if (id.0 as usize) >= g.consumer_filters.len() {
                g.consumer_filters.resize((id.0 as usize) + 1, Vec::new());
            }
            g.consumer_filters[id.0 as usize] = filter.to_vec();
        })
    }

    /// The subject slice this consumer holds. Empty = none recorded.
    pub fn consumer_filter(&self, id: ConsumerId) -> Vec<u8> {
        let g = self.inner.lock();
        g.consumer_filters
            .get(id.0 as usize)
            .cloned()
            .unwrap_or_default()
    }

    /// Filters held by every consumer on `stream` other than `except`.
    pub fn sibling_consumer_filters(&self, stream: StreamId, except: ConsumerId) -> Vec<Vec<u8>> {
        let g = self.inner.lock();
        g.consumers_by_name
            .values()
            .filter(|c| c.0 != except.0)
            .filter(|c| g.consumer_stream.get(c.0 as usize).copied() == Some(stream.0))
            .filter_map(|c| g.consumer_filters.get(c.0 as usize).cloned())
            .filter(|f| !f.is_empty())
            .collect()
    }

    /// The subject slice this stream owns. Empty = none declared.
    pub fn stream_filter(&self, seq: StreamId) -> Vec<u8> {
        let g = self.inner.lock();
        g.stream_filters
            .get(seq.0 as usize)
            .cloned()
            .unwrap_or_default()
    }

    /// Sentinels returned by `get_or_create_stream_named`. Public so the
    /// dispatcher can distinguish slot-full vs collision without inventing
    /// a wire error code.
    pub const STREAM_SLOT_FULL_SENTINEL: u32 = u32::MAX;
    pub const STREAM_COLLISION_SENTINEL: u32 = u32::MAX - 1;

    /// Lookup only — returns `None` if `wire_id` was never registered.
    /// **F1 hot path**: lock-free `ArcSwap` load, then HashMap lookup.
    #[inline]
    pub fn stream_seq(&self, wire_id: u32) -> Option<StreamId> {
        self.hot.load().streams_by_wire.get(&wire_id).copied()
    }

    /// `stream_seq` and the limits of that stream, in one `ArcSwap` load.
    #[inline]
    pub fn publish_rules(&self, wire_id: u32) -> Option<PublishRules> {
        let hot = self.hot.load();
        let stream = *hot.streams_by_wire.get(&wire_id)?;
        let i = stream.0 as usize;
        Some(PublishRules {
            stream,
            window_ms: hot.streams_idempotency_window_ms.get(i).copied().unwrap_or(0),
            quota: hot.stream_quotas.get(i).copied().unwrap_or_default(),
        })
    }

    /// Reverse translation: engine seq id → wire id.
    #[inline]
    pub fn stream_wire(&self, seq: StreamId) -> Option<u32> {
        self.hot
            .load()
            .streams_seq_to_wire
            .get(seq.0 as usize)
            .copied()
            .filter(|&w| w != 0)
    }

    /// Reverse-lookup a stream's registered name by its engine seq id.
    /// Cold path: takes the `inner` mutex. Returns `None` if the seq id
    /// isn't currently mapped.
    ///
    /// Used by the cluster dispatch path to translate a leader-local
    /// consumer id into a wire-stable `(stream_name, consumer_name)`
    /// pair before proposing DeleteConsumer through Raft — followers
    /// then resolve the pair to their own local ids.
    pub fn stream_name(&self, seq: StreamId) -> Option<Vec<u8>> {
        let wire = self.stream_wire(seq)?;
        let g = self.inner.lock();
        g.streams_name_by_wire.get(&wire).cloned()
    }

    /// Reverse-lookup a consumer's registered name by its engine id.
    /// Cold path: takes the `inner` mutex and linearly scans
    /// `consumers_by_name`. Returns `None` if the id isn't currently
    /// registered.
    ///
    /// Peer to [`stream_name`], used by the cluster dispatch path.
    pub fn consumer_name(&self, id: ConsumerId) -> Option<Vec<u8>> {
        let g = self.inner.lock();
        g.consumers_by_name
            .iter()
            .find_map(|((_, name), &v)| if v == id { Some(name.clone()) } else { None })
    }

    /// Drop a stream mapping. The slot is returned to `stream_pool`
    /// (ROB-29) so a later `get_or_create_stream` can recycle it; the
    /// pool bumps the slot's generation on reuse so stale `(slot, gen)`
    /// pairs fail `is_stream_current`.
    pub fn remove_stream(&self, wire_id: u32) -> Option<StreamId> {
        self.with_inner_swap(|g| {
            let removed = g.streams_by_wire.remove(&wire_id)?;
            g.streams_name_by_wire.remove(&wire_id);
            if let Some(slot) = g.streams_seq_to_wire.get_mut(removed.0 as usize) {
                *slot = 0;
            }
            if let Some(slot) = g.streams_idempotency_window_ms.get_mut(removed.0 as usize) {
                *slot = 0;
            }
            if let Some(slot) = g.streams_replicas.get_mut(removed.0 as usize) {
                *slot = 0;
            }
            if let Some(slot) = g.stream_quotas.get_mut(removed.0 as usize) {
                *slot = StreamQuota::default();
            }
            // Release the claimed slice, or the filter blocks every future
            // create for as long as the process lives.
            if let Some(slot) = g.stream_filters.get_mut(removed.0 as usize) {
                slot.clear();
            }
            let _ = g.stream_pool.free(removed.0);
            Some(removed)
        })
    }

    /// `true` iff `id` is the slot's current generation — i.e. it was
    /// allocated by the most recent `get_or_create_stream*` for that
    /// slot and has not since been freed and recycled. Anti-ABA check
    /// for callers that persist `(StreamId, generation)` pairs
    /// (ROB-29). `generation` is obtained from `stream_generation`.
    pub fn is_stream_current(&self, id: StreamId, generation: u32) -> bool {
        let g = self.inner.lock();
        g.stream_pool.is_current(id.0, generation)
    }

    /// Current generation for `id`'s slot, or `None` if the slot was
    /// never allocated.
    pub fn stream_generation(&self, id: StreamId) -> Option<u32> {
        let g = self.inner.lock();
        g.stream_pool.generation(id.0)
    }

    /// Set the idempotency window for an already-allocated stream. A
    /// non-zero value enables per-stream dedup on the publish hot
    /// path (the value is checked by `stream_idempotency_window_ms`).
    /// A zero value disables it. Setting on an unknown `seq` is a
    /// silent no-op (defensive — recovery may replay out of order).
    ///
    /// **F39**: clamp once here at set time.
    pub fn set_stream_idempotency(&self, seq: StreamId, window_ms: u32) {
        let clamped = window_ms.min(Self::MAX_IDEMPOTENCY_WINDOW_MS);
        self.with_inner_swap(|g| {
            let idx = seq.0 as usize;
            if idx >= g.streams_idempotency_window_ms.len() {
                g.streams_idempotency_window_ms.resize(idx + 1, 0);
            }
            g.streams_idempotency_window_ms[idx] = clamped;
        });
    }

    /// Get the idempotency window for a stream. Returns `0` when the
    /// stream doesn't exist or when idempotency is disabled.
    ///
    /// **F1 hot path**: lock-free `ArcSwap` load + indexed `Vec<u32>`
    /// access — branch-predictor learns the value almost always is 0.
    #[inline]
    pub fn stream_idempotency_window_ms(&self, seq: StreamId) -> u32 {
        self.hot
            .load()
            .streams_idempotency_window_ms
            .get(seq.0 as usize)
            .copied()
            .unwrap_or(0)
    }

    // ── Stream replicas ───────────────────────────────────────────────────

    /// Set the replication factor for a stream. 1 = no replication (default).
    pub fn set_stream_replicas(&self, seq: StreamId, replicas: u8) {
        self.with_inner_swap(|g| {
            let idx = seq.0 as usize;
            if idx >= g.streams_replicas.len() {
                g.streams_replicas.resize(idx + 1, 1); // default 1 = no repl
            }
            g.streams_replicas[idx] = replicas.max(1); // min 1
        });
    }

    /// Get the replication factor for a stream. Returns 1 when unknown.
    #[inline]
    pub fn stream_replicas(&self, seq: StreamId) -> u8 {
        self.hot
            .load()
            .streams_replicas
            .get(seq.0 as usize)
            .copied()
            .unwrap_or(1)
    }

    // ── Stream quotas ──────────────────────────────────────────────────────

    /// Set the quota limits for an already-allocated stream. Called at
    /// `CreateStream` time. Values of `0` mean unlimited for that
    /// dimension.
    pub fn set_stream_quota(&self, seq: StreamId, max_msgs: u64, max_bytes: u64, discard: u8) {
        self.with_inner_swap(|g| {
            let idx = seq.0 as usize;
            if idx >= g.stream_quotas.len() {
                g.stream_quotas.resize(idx + 1, StreamQuota::default());
            }
            g.stream_quotas[idx] = StreamQuota {
                max_msgs,
                max_bytes,
                discard,
            };
        });
    }

    /// Look up the quota for a stream. Returns `None` if the stream
    /// doesn't exist or has no quota.
    ///
    /// **Hot path**: lock-free `ArcSwap` load + indexed `Vec` access.
    #[inline]
    pub fn stream_quota(&self, seq: StreamId) -> Option<StreamQuota> {
        self.hot.load().stream_quotas.get(seq.0 as usize).copied()
    }

    // ── Consumers ──────────────────────────────────────────────────────────

    /// Resolve `(stream, name)` → `ConsumerId`, allocating a fresh
    /// sequential id the first time the pair is seen. The `created` flag
    /// is `true` only on first allocation. GAP-6: namespacing by stream
    /// prevents cross-stream aliasing.
    pub fn get_or_create_consumer(&self, stream: StreamId, name: &[u8]) -> (ConsumerId, bool) {
        self.with_inner_swap(|g| {
            let key = (stream, name.to_vec());
            if let Some(&id) = g.consumers_by_name.get(&key) {
                return (id, false);
            }
            // B1: same admission check as `get_or_create_stream`.
            // Sentinel `ConsumerId(u32::MAX)` with `created=false`
            // signals "no slots" to the dispatcher.
            let Ok((slot, _gen)) = g.consumer_pool.alloc() else {
                return (ConsumerId(u32::MAX), false);
            };
            let id = ConsumerId(slot);
            g.consumers_by_name.insert(key, id);
            // Reserve a slot in `consumer_stream` so future
            // `set_consumer_stream` writes can land directly. Until the
            // caller binds a stream, the slot stays UNSET.
            let idx = id.0 as usize;
            if idx >= g.consumer_stream.len() {
                g.consumer_stream.resize(idx + 1, CONSUMER_STREAM_UNSET);
            }
            (id, true)
        })
    }

    /// Lookup only — returns `None` if the (stream, name) pair has never
    /// been registered.
    pub fn consumer_id(&self, stream: StreamId, name: &[u8]) -> Option<ConsumerId> {
        let key = (stream, name.to_vec());
        self.inner
            .lock()
            .consumers_by_name
            .get(&key)
            .copied()
    }

    /// Drop a consumer mapping by (stream, name). Removes the composite
    /// key→id mapping and every reverse index keyed by that id, so a
    /// subsequent `consumer_id`, `consumer_queue`, `consumer_stream` or
    /// `consumer_deliver_policy` all return `None`. The slot is returned
    /// to `consumer_pool` (ROB-29) for recycling.
    pub fn remove_consumer(&self, stream: StreamId, name: &[u8]) -> Option<ConsumerId> {
        self.with_inner_swap(|g| {
            let key = (stream, name.to_vec());
            let removed = g.consumers_by_name.remove(&key)?;
            if let Some(queue) = g.consumer_queue.remove(&removed) {
                Self::release_queue_locked(g, queue);
            }
            if let Some(slot) = g.consumer_stream.get_mut(removed.0 as usize) {
                *slot = CONSUMER_STREAM_UNSET;
            }
            g.consumer_deliver.remove(&removed);
            g.consumer_progress.remove(&removed);
            let _ = g.consumer_pool.free(removed.0);
            Some(removed)
        })
    }

    /// `true` iff `id` is the slot's current generation — i.e. it was
    /// allocated by the most recent `get_or_create_consumer` for that
    /// slot and has not since been freed and recycled. Anti-ABA check
    /// for callers that persist `(ConsumerId, generation)` pairs
    /// (ROB-29). `generation` is obtained from `consumer_generation`.
    pub fn is_consumer_current(&self, id: ConsumerId, generation: u32) -> bool {
        let g = self.inner.lock();
        g.consumer_pool.is_current(id.0, generation)
    }

    /// Current generation for `id`'s slot, or `None` if the slot was
    /// never allocated.
    pub fn consumer_generation(&self, id: ConsumerId) -> Option<u32> {
        let g = self.inner.lock();
        g.consumer_pool.generation(id.0)
    }

    /// Return the `ConsumerId`s currently registered against
    /// `stream_id`. Used by the `DeleteStream` wire handler to figure
    /// out which consumers it must also drop from NameRegistry so the
    /// engine's cascade removal stays in lock-step with the wire-name
    /// → id mapping. O(N) scan of `consumer_stream`; DeleteStream is
    /// a cold admin path.
    pub fn consumers_for_stream(&self, stream_id: StreamId) -> Vec<ConsumerId> {
        let g = self.inner.lock();
        let target = stream_id.0;
        g.consumer_stream
            .iter()
            .enumerate()
            .filter_map(|(i, &sid)| {
                if sid != CONSUMER_STREAM_UNSET && sid == target {
                    Some(ConsumerId(i as u32))
                } else {
                    None
                }
            })
            .collect()
    }

    /// Drop a consumer mapping by ID (reverse lookup). The slot is
    /// returned to `consumer_pool` (ROB-29) for recycling.
    pub fn remove_consumer_by_id(&self, id: ConsumerId) -> Option<Vec<u8>> {
        self.with_inner_swap(|g| {
            let key = g.consumers_by_name.iter().find_map(|(k, &v)| {
                if v == id {
                    Some(k.clone())
                } else {
                    None
                }
            })?;
            let name = key.1.clone();
            g.consumers_by_name.remove(&key);
            if let Some(queue) = g.consumer_queue.remove(&id) {
                Self::release_queue_locked(g, queue);
            }
            if let Some(slot) = g.consumer_stream.get_mut(id.0 as usize) {
                *slot = CONSUMER_STREAM_UNSET;
            }
            g.consumer_deliver.remove(&id);
            g.consumer_progress.remove(&id);
            let _ = g.consumer_pool.free(id.0);
            Some(name)
        })
    }

    // ── Queues ─────────────────────────────────────────────────────────────

    /// Resolve `(seq_stream, group)` → `QueueId` and take one hold on it,
    /// allocating an id the first time the tuple is seen. The caller owns
    /// the hold: a consumer keeps it for its lifetime (dropped by
    /// `remove_consumer*`), anything else gives it back with
    /// [`Self::release_queue`].
    ///
    /// `None` once `MAX_SLOT_COUNT` ids are held: every QueueId indexes a
    /// fixed slice in the shard counters, so the caller must refuse the
    /// create — same contract as the stream and consumer pools (B1).
    pub fn get_or_create_queue(&self, stream: StreamId, group: &[u8]) -> Option<QueueId> {
        // Queues only live in `Inner`; no snapshot rebuild needed for them.
        let mut g = self.inner.lock();
        let key = (stream, group.to_vec());
        let id = match g.queues_by_key.get(&key) {
            Some(&id) => id,
            None => {
                let id = match g.free_queues.pop() {
                    Some(slot) => QueueId(slot),
                    None if g.next_queue < Self::MAX_SLOT_COUNT => {
                        g.next_queue += 1;
                        QueueId(g.next_queue - 1)
                    }
                    None => return None,
                };
                g.queues_by_key.insert(key, id);
                id
            }
        };
        *g.queue_refs.entry(id).or_insert(0) += 1;
        Some(id)
    }

    /// Give back one hold taken by [`Self::get_or_create_queue`].
    pub fn release_queue(&self, queue: QueueId) {
        let mut g = self.inner.lock();
        Self::release_queue_locked(&mut g, queue);
    }

    /// The id is recycled only when its last holder is gone, so a group shared
    /// by concurrent creates never splits across two ids.
    fn release_queue_locked(g: &mut Inner, queue: QueueId) {
        if queue == QueueId(0) {
            return;
        }
        let Some(refs) = g.queue_refs.get_mut(&queue) else {
            return;
        };
        *refs -= 1;
        if *refs > 0 {
            return;
        }
        g.queue_refs.remove(&queue);
        g.queues_by_key.retain(|_, q| *q != queue);
        g.free_queues.push(queue.0);
    }

    /// Translate a client-chosen subscription id into a broker-unique one.
    ///
    /// The client numbers its subscriptions within its own connection, so the
    /// same number arrives from every connection. Folding the connection in
    /// makes it unique; repeating the same pair returns the same id, which is
    /// what makes a re-subscribe idempotent instead of leaking a slot.
    ///
    /// `None` when the pair is new and the connection already holds
    /// `max_subscriptions_per_conn` subscriptions. `Some((id, true))` for a
    /// new translation, which the caller rolls back with
    /// [`Self::forget_subscription`] if the subscribe then fails.
    pub fn resolve_subscription(
        &self,
        connection_id: u64,
        client_id: u32,
        consumer: ConsumerId,
    ) -> Option<(SubscriptionId, bool)> {
        let mut g = self.inner.lock();
        let key = (connection_id, client_id);
        if let Some(entry) = g.subscriptions_by_conn.get_mut(&key) {
            entry.1 = consumer;
            return Some((entry.0, false));
        }
        let held = g.subscription_counts.get(&connection_id).copied().unwrap_or(0);
        if g.max_subscriptions_per_conn > 0 && held >= g.max_subscriptions_per_conn {
            return None;
        }
        let id = SubscriptionId(g.next_subscription);
        g.next_subscription += 1;
        g.subscriptions_by_conn.insert(key, (id, consumer));
        *g.subscription_counts.entry(connection_id).or_insert(0) += 1;
        Some((id, true))
    }

    /// The broker id of a subscription the connection opened, if it did.
    pub fn subscription_for(&self, connection_id: u64, client_id: u32) -> Option<SubscriptionId> {
        let g = self.inner.lock();
        g.subscriptions_by_conn.get(&(connection_id, client_id)).map(|e| e.0)
    }

    /// Cap on live subscriptions per connection (0 = unlimited).
    pub fn set_max_subscriptions_per_conn(&self, max: u32) {
        self.inner.lock().max_subscriptions_per_conn = max;
    }

    /// Drop one translation — a subscribe that failed after resolving.
    pub fn forget_subscription(&self, connection_id: u64, client_id: u32) {
        let mut g = self.inner.lock();
        if g.subscriptions_by_conn.remove(&(connection_id, client_id)).is_some() {
            Self::uncount_subscriptions(&mut g, connection_id, 1);
        }
    }

    /// Drop the translations of `consumer` on a connection — an Unsubscribe
    /// that names only the consumer retires all of them.
    pub fn drop_consumer_subscriptions(&self, connection_id: u64, consumer: ConsumerId) {
        let mut g = self.inner.lock();
        let before = g.subscriptions_by_conn.len();
        g.subscriptions_by_conn
            .retain(|&(conn, _), &mut (_, c)| conn != connection_id || c != consumer);
        let dropped = (before - g.subscriptions_by_conn.len()) as u32;
        Self::uncount_subscriptions(&mut g, connection_id, dropped);
    }

    /// Forget every subscription a connection owned. Called on disconnect —
    /// the bindings are already retired by the engine, and leaving the
    /// translations behind would pin ids for a connection that is gone.
    pub fn drop_connection_subscriptions(&self, connection_id: u64) {
        let mut g = self.inner.lock();
        g.subscriptions_by_conn.retain(|&(conn, _), _| conn != connection_id);
        g.subscription_counts.remove(&connection_id);
    }

    fn uncount_subscriptions(g: &mut Inner, connection_id: u64, n: u32) {
        if let Some(held) = g.subscription_counts.get_mut(&connection_id) {
            *held = held.saturating_sub(n);
            if *held == 0 {
                g.subscription_counts.remove(&connection_id);
            }
        }
    }

    /// Record a consumer's resolved queue id so subsequent `Subscribe`
    /// frames (which carry no group) can recover it without re-deriving.
    pub fn set_consumer_queue(&self, consumer: ConsumerId, queue: QueueId) {
        self.inner
            .lock()
            .consumer_queue
            .insert(consumer, queue);
    }

    /// Record a consumer's owning stream so v2 `SubFrame` (which has no
    /// `stream_id` in its body) can recover the routing target from just
    /// the `ConsumerId`. Should be set together with `set_consumer_queue`.
    pub fn set_consumer_stream(&self, consumer: ConsumerId, stream: StreamId) {
        self.with_inner_swap(|g| {
            let idx = consumer.0 as usize;
            if idx >= g.consumer_stream.len() {
                g.consumer_stream.resize(idx + 1, CONSUMER_STREAM_UNSET);
            }
            g.consumer_stream[idx] = stream.0;
        });
    }

    /// Look up the queue id previously associated with `consumer`.
    pub fn consumer_queue(&self, consumer: ConsumerId) -> Option<QueueId> {
        self.inner
            .lock()
            .consumer_queue
            .get(&consumer)
            .copied()
    }

    /// Look up the owning stream of `consumer`.
    ///
    /// **F1 hot path**: lock-free `ArcSwap` load + indexed `Vec<u32>`
    /// access — every ack/nack/disconnect frame hits this path.
    #[inline]
    pub fn consumer_stream(&self, consumer: ConsumerId) -> Option<StreamId> {
        let snap = self.hot.load();
        let slot = *snap.consumer_stream.get(consumer.0 as usize)?;
        if slot == CONSUMER_STREAM_UNSET {
            None
        } else {
            Some(StreamId(slot))
        }
    }

    /// Store deliver policy for a consumer (set at CreateConsumer time).
    pub fn set_consumer_deliver_policy(
        &self,
        consumer: ConsumerId,
        deliver_policy: u8,
        start_seq: u64,
    ) {
        self.inner
            .lock()
            .consumer_deliver
            .insert(consumer, (deliver_policy, start_seq));
    }

    /// Look up the deliver policy for a consumer. Returns `(policy, start_seq)`.
    pub fn consumer_deliver_policy(&self, consumer: ConsumerId) -> Option<(u8, u64)> {
        self.inner
            .lock()
            .consumer_deliver
            .get(&consumer)
            .copied()
    }

    // ── Consumer progress ─────────────────────────────────────────────────

    /// How far `consumer` got, in full: a slice that is not in `now` is
    /// forgotten. None of the others goes back.
    pub fn set_consumer_progress(&self, consumer: ConsumerId, mut now: Progress) {
        let mut g = self.inner.lock();
        if !g.has_consumer(consumer) {
            return;
        }
        let before = g.consumer_progress.entry(consumer).or_default();
        for (slice, done) in &mut now {
            if let Some(known) = before.remove(slice).filter(|known| known.is_past(done)) {
                *done = known;
            }
        }
        *before = now;
    }

    /// What one record of the command log says about it.
    pub fn restore_consumer_progress(&self, consumer: ConsumerId, slice: Slice, done: Done) {
        let mut g = self.inner.lock();
        if g.has_consumer(consumer) {
            advance(g.consumer_progress.entry(consumer).or_default(), slice, done);
        }
    }

    pub fn consumer_progress(&self, consumer: ConsumerId) -> Progress {
        let g = self.inner.lock();
        g.consumer_progress.get(&consumer).cloned().unwrap_or_default()
    }

    /// `(consumer, generation of its id, progress)` for all of them. Cold:
    /// one short lock per sweep of the persister.
    pub fn progress_snapshot(&self) -> Vec<(ConsumerId, u32, Progress)> {
        let g = self.inner.lock();
        let generation = |id: ConsumerId| g.consumer_pool.generation(id.0).unwrap_or(0);
        let all = g.consumer_progress.iter();
        all.map(|(&id, progress)| (id, generation(id), progress.clone())).collect()
    }

    /// The ids of the streams and those of the consumers: which are in use,
    /// and which one the next will get.
    pub fn id_pools(&self) -> (PoolSnapshot, PoolSnapshot) {
        let g = self.inner.lock();
        (g.stream_pool.snapshot(), g.consumer_pool.snapshot())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// AUDIT N-18. One panic while the registry lock was held poisoned the
    /// std Mutex, and every later call — every create, subscribe and ack
    /// path that touches the registry — panicked on `expect("poisoned")`.
    #[test]
    fn a_panic_under_the_lock_does_not_take_the_registry_down() {
        let r = NameRegistry::new();
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            r.with_inner_swap(|_| panic!("a bug while holding the lock"));
        }));
        let survived = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            r.get_or_create_stream(7).0
        }));
        assert!(survived.is_ok(), "the registry stayed unusable after one panic under its lock");
    }

    #[test]
    fn m7_named_variant_detects_collision() {
        let r = NameRegistry::new();
        // Two distinct names colliding on the same wire_id.
        let wire = 0xC0FF_EE00;
        let (id_a, created_a) = r.get_or_create_stream_named(wire, b"alpha");
        assert!(created_a);
        assert_eq!(id_a, StreamId(0));

        // Same name + same wire — idempotent reuse.
        let (id_again, created_again) = r.get_or_create_stream_named(wire, b"alpha");
        assert!(!created_again);
        assert_eq!(id_again, id_a);

        // Different name + same wire — collision sentinel.
        let (id_collide, created_collide) = r.get_or_create_stream_named(wire, b"beta");
        assert!(!created_collide);
        assert_eq!(id_collide.raw(), NameRegistry::STREAM_COLLISION_SENTINEL);
        // Slot count unchanged: collision must not burn a fresh id.
        assert!(r.stream_slots_available());
    }

    #[test]
    fn streams_translate_wire_to_sequential() {
        let r = NameRegistry::new();
        // Two arbitrary 32-bit hash values such as wire_hash_32 would produce.
        let w_a = 0xDEAD_BEEF;
        let w_b = 0x1234_5678;
        assert_eq!(r.get_or_create_stream(w_a), (StreamId(0), true));
        assert_eq!(r.get_or_create_stream(w_b), (StreamId(1), true));
        assert_eq!(r.get_or_create_stream(w_a), (StreamId(0), false));
        assert_eq!(r.stream_seq(w_a), Some(StreamId(0)));
        assert_eq!(r.stream_seq(w_b), Some(StreamId(1)));
        assert_eq!(r.stream_seq(0xCAFE), None);
    }

    #[test]
    fn streams_reverse_lookup_for_list_replies() {
        let r = NameRegistry::new();
        let w = 0x9999_AAAA;
        let (seq, _) = r.get_or_create_stream(w);
        assert_eq!(r.stream_wire(seq), Some(w));
    }

    #[test]
    fn stream_remove_clears_reverse_and_recycles_slot() {
        let r = NameRegistry::new();
        r.get_or_create_stream(0x1);
        r.get_or_create_stream(0x2);
        let gen_before = r.stream_generation(StreamId(0));
        r.remove_stream(0x1);
        // Reverse slot is cleared.
        assert_eq!(r.stream_wire(StreamId(0)), None);
        // ROB-29: freed slot 0 is recycled by the next allocation instead
        // of growing past it.
        assert_eq!(r.get_or_create_stream(0x3), (StreamId(0), true));
        // Recycling bumps the generation, so the old (slot, gen) pair is
        // stale even though the raw slot number was reused.
        assert_ne!(r.stream_generation(StreamId(0)), gen_before);
        assert!(!r.is_stream_current(StreamId(0), gen_before.unwrap()));
        // Next fresh allocation grows past both recycled and live slots.
        assert_eq!(r.get_or_create_stream(0x4), (StreamId(2), true));
    }

    #[test]
    fn queue_groups_share_one_id_per_stream_group_pair() {
        let r = NameRegistry::new();
        let s0 = StreamId(0);
        let s1 = StreamId(1);
        // Same stream + same group → same queue (round-robin sharing).
        let q_a = r.get_or_create_queue(s0, b"workers").unwrap();
        let q_b = r.get_or_create_queue(s0, b"workers").unwrap();
        assert_eq!(q_a, q_b);
        // Same group on a different stream → different queue.
        let q_other_stream = r.get_or_create_queue(s1, b"workers").unwrap();
        assert_ne!(q_a, q_other_stream);
        // Different group on the same stream → different queue.
        let q_other_group = r.get_or_create_queue(s0, b"audit").unwrap();
        assert_ne!(q_a, q_other_group);
    }

    #[test]
    fn consumer_queue_round_trips() {
        let r = NameRegistry::new();
        let s = StreamId(0);
        let (c, _) = r.get_or_create_consumer(s, b"alice");
        let q = r.get_or_create_queue(s, b"workers").unwrap();
        r.set_consumer_queue(c, q);
        assert_eq!(r.consumer_queue(c), Some(q));
        // Removing the consumer also drops the queue association.
        r.remove_consumer(s, b"alice");
        assert_eq!(r.consumer_queue(c), None);
    }

    #[test]
    fn consumers_are_sequential_by_stream_name() {
        let r = NameRegistry::new();
        let s = StreamId(0);
        assert_eq!(r.get_or_create_consumer(s, b"alice"), (ConsumerId(1), true));
        assert_eq!(r.get_or_create_consumer(s, b"bob"), (ConsumerId(2), true));
        assert_eq!(
            r.get_or_create_consumer(s, b"alice"),
            (ConsumerId(1), false)
        );
        assert_eq!(r.consumer_id(s, b"alice"), Some(ConsumerId(1)));
        // GAP-6: same name on a different stream → different ConsumerId.
        let s2 = StreamId(1);
        assert_eq!(
            r.get_or_create_consumer(s2, b"alice"),
            (ConsumerId(3), true)
        );
    }

    #[test]
    fn consumer_stream_lookup_is_lock_free_round_trip() {
        let r = NameRegistry::new();
        let s = StreamId(7);
        let (c, _) = r.get_or_create_consumer(s, b"alice");
        r.set_consumer_stream(c, s);
        assert_eq!(r.consumer_stream(c), Some(s));
        assert_eq!(r.consumer_stream(ConsumerId(999)), None);
    }

    #[test]
    fn consumers_for_stream_via_dense_index() {
        let r = NameRegistry::new();
        let s = StreamId(3);
        let (c1, _) = r.get_or_create_consumer(s, b"alice");
        let (c2, _) = r.get_or_create_consumer(StreamId(4), b"bob");
        let (c3, _) = r.get_or_create_consumer(s, b"carol");
        r.set_consumer_stream(c1, s);
        r.set_consumer_stream(c2, StreamId(4));
        r.set_consumer_stream(c3, s);
        let mut found = r.consumers_for_stream(s);
        found.sort_by_key(|c| c.0);
        assert_eq!(found, vec![c1, c3]);
    }

    /// ROB-29: consumer slots are recycled via `IdPool` after delete,
    /// with a generation bump preventing stale-ID reuse.
    #[test]
    fn consumer_slot_recycled_after_delete_with_generation_bump() {
        let r = NameRegistry::new();
        let s = StreamId(0);
        let (alice, _) = r.get_or_create_consumer(s, b"alice");
        let (bob, _) = r.get_or_create_consumer(s, b"bob");
        assert_eq!(alice, ConsumerId(1));
        assert_eq!(bob, ConsumerId(2));

        let gen_before = r.consumer_generation(alice).unwrap();
        assert!(r.is_consumer_current(alice, gen_before));

        r.remove_consumer(s, b"alice");

        // Freed slot 1 is recycled by the next create instead of growing
        // past bob's slot.
        let (carol, created) = r.get_or_create_consumer(s, b"carol");
        assert!(created);
        assert_eq!(carol, ConsumerId(1));

        // Same raw slot, but the generation moved on — stale references
        // to the old `alice` (slot=1, gen=gen_before) must not be
        // mistaken for `carol`.
        assert_ne!(r.consumer_generation(carol).unwrap(), gen_before);
        assert!(!r.is_consumer_current(alice, gen_before));
        assert!(r.is_consumer_current(carol, r.consumer_generation(carol).unwrap()));
    }

    /// AUDIT R-03. Every QueueId indexes a fixed `SLOT_COUNT` slice in the
    /// server's counters, so the registry must never mint one past it —
    /// a fresh `(stream, group)` per job is enough to get there.
    #[test]
    fn queue_ids_stay_inside_the_slot_space() {
        let r = NameRegistry::new();
        let (stream, _) = r.get_or_create_stream(0xA0D1_7001);
        let mut refused = 0;
        for i in 0..=NameRegistry::MAX_SLOT_COUNT {
            match r.get_or_create_queue(stream, format!("job-{i}").as_bytes()) {
                Some(id) => assert!(
                    id.0 < NameRegistry::MAX_SLOT_COUNT,
                    "group #{i} got QueueId {} — past the {} slots the counters hold",
                    id.0,
                    NameRegistry::MAX_SLOT_COUNT
                ),
                None => refused += 1,
            }
        }
        assert!(refused > 0, "past capacity the registry must refuse, not wrap");
        // A group that already has an id keeps getting it at capacity.
        assert!(r.get_or_create_queue(stream, b"job-0").is_some());
    }

    fn progress(of: &[(&str, u64, &[u64])]) -> Progress {
        let slice = |filter: &str| Slice {
            filters: vec![filter.as_bytes().to_vec()].into(),
            origin: 1,
        };
        let done = |top, open: &[u64]| Done { top, open: open.to_vec() };
        of.iter().map(|&(filter, top, open)| (slice(filter), done(top, open))).collect()
    }

    #[test]
    fn progress_goes_forward_and_ends_with_its_consumer() {
        let r = NameRegistry::new();
        let (stream, _) = r.get_or_create_stream(7);
        let (id, _) = r.get_or_create_consumer(stream, b"c");
        r.set_consumer_progress(id, progress(&[("a", 5, &[])]));
        assert!(r.consumer_progress(id).is_empty(), "not a consumer yet");

        r.set_consumer_stream(id, stream);
        let known: [(&str, u64, &[u64]); 4] =
            [("a", 9, &[2]), ("b", 7, &[]), ("c", 7, &[3, 4]), ("gone", 1, &[])];
        for (slice, done) in progress(&known) {
            r.restore_consumer_progress(id, slice, done);
        }
        r.set_consumer_progress(id, progress(&[("a", 5, &[]), ("b", 8, &[6]), ("c", 7, &[4])]));
        let further: [(&str, u64, &[u64]); 3] = [("a", 9, &[2]), ("b", 8, &[6]), ("c", 7, &[4])];
        assert_eq!(r.consumer_progress(id), progress(&further));

        r.remove_consumer(stream, b"c");
        let (again, _) = r.get_or_create_consumer(stream, b"other");
        r.set_consumer_stream(again, stream);
        assert_eq!(again, id, "the id is recycled");
        assert!(r.consumer_progress(again).is_empty());
    }
}
