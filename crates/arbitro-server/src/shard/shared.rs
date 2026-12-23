//! What the drain and the command worker of a shard share.
//!
//! - `SharedCounters`: messages in flight and pauses, as atomics.
//! - `SnapshotSwap<DrainSnapshot>`: who is subscribed to what. The command
//!   worker replaces it, the drain reads it.
//! - `NotifyRing`: what the drain tells the command worker. The other way
//!   goes through `drain_events.rs`.

use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::Arc;

use crate::shard::place::{PlaceDef, PlaceId};
use crate::shard::worker::ActiveBinding;
use arbitro_engine_v2::catalog::match_table::MatchTable;
use arbitro_engine_v2::command::DeliveredEntry;
use arbitro_engine_v2::types::*;
use smallvec::SmallVec;

/// Slots for consumers and for queues. Creation refuses an id past them.
const SLOT_COUNT: usize = 4096;

// ── SharedCounters ─────────────────────────────────────────────────────────

/// The drain adds what it gives, the command worker takes off what comes back.
pub struct SharedCounters {
    /// Messages in flight by `ConsumerId`.
    consumer: Box<[AtomicU32]>,
    /// Messages in flight by `QueueId`.
    queue: Box<[AtomicU32]>,
    paused: Box<[AtomicBool]>,
}

impl Default for SharedCounters {
    fn default() -> Self {
        Self::new()
    }
}

impl SharedCounters {
    pub fn new() -> Self {
        let zeros = || (0..SLOT_COUNT).map(|_| AtomicU32::new(0)).collect();
        Self {
            consumer: zeros(),
            queue: zeros(),
            paused: (0..SLOT_COUNT).map(|_| AtomicBool::new(false)).collect(),
        }
    }

    #[inline]
    pub fn inc_inflight(&self, consumer_id: u32, queue_id: u32) {
        self.consumer[consumer_id as usize].fetch_add(1, Ordering::Relaxed);
        // Same bound check indexing already paid; an id past the slice is
        // refused at creation, so this never skips a live queue.
        if let Some(q) = self.queue.get(queue_id as usize) {
            q.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Clamps at 0. A wrapped counter makes `consumer_has_capacity` false for
    /// ever and wedges the consumer plus its whole queue group.
    #[inline]
    fn saturating_dec(slot: &AtomicU32, count: u32) {
        let mut cur = slot.load(Ordering::Relaxed);
        loop {
            let new = cur.saturating_sub(count);
            match slot.compare_exchange_weak(cur, new, Ordering::Relaxed, Ordering::Relaxed) {
                Ok(_) => return,
                Err(observed) => cur = observed,
            }
        }
    }

    #[inline]
    pub fn dec_inflight(&self, consumer_id: u32, queue_id: u32) {
        self.dec_inflight_bulk(consumer_id, queue_id, 1);
    }

    #[inline]
    pub fn dec_inflight_bulk(&self, consumer_id: u32, queue_id: u32, count: u32) {
        Self::saturating_dec(&self.consumer[consumer_id as usize], count);
        if let Some(q) = self.queue.get(queue_id as usize) {
            Self::saturating_dec(q, count);
        }
    }

    #[inline]
    pub fn consumer_inflight(&self, consumer_id: u32) -> u32 {
        self.consumer[consumer_id as usize].load(Ordering::Relaxed)
    }

    #[inline]
    pub fn consumer_has_capacity(&self, consumer_id: u32, max_inflight: u32) -> bool {
        self.consumer_inflight(consumer_id) < max_inflight
    }

    #[inline]
    pub fn is_paused(&self, consumer_id: u32) -> bool {
        self.paused[consumer_id as usize].load(Ordering::Relaxed)
    }

    #[inline]
    pub fn set_paused(&self, consumer_id: u32, val: bool) {
        self.paused[consumer_id as usize].store(val, Ordering::Relaxed);
    }
}

// ── DrainSnapshot ──────────────────────────────────────────────────────────

/// Who is subscribed to what. Built anew on every subscribe, unsubscribe,
/// create and delete, and read by the drain once per cycle.
pub(in crate::shard) struct DrainSnapshot {
    /// `MatchEntry.binding_idx` is an index into this.
    pub bindings: Arc<[ActiveBinding]>,
    /// By `StreamId`. `None` = no stream.
    pub match_tables: Vec<Option<MatchTable>>,
    /// Every place of the shard, those without a reader too.
    pub places: Vec<PlaceDef>,
    /// By `StreamId`: is anybody subscribed to it?
    pub streams_read: Vec<bool>,
    /// By `StreamId`. 0 = its messages never expire.
    pub stream_max_age_ms: Vec<u64>,
    /// By `StreamId`. A message below it belongs to a deleted stream that had
    /// the same id. 0 = no filter.
    pub stream_created_at_seq: Vec<u64>,
}

impl DrainSnapshot {
    pub(in crate::shard) fn empty() -> Self {
        Self {
            bindings: Arc::from(Vec::new()),
            match_tables: Vec::new(),
            places: Vec::new(),
            streams_read: Vec::new(),
            stream_max_age_ms: Vec::new(),
            stream_created_at_seq: Vec::new(),
        }
    }
}

// ── SnapshotSwap ───────────────────────────────────────────────────────────

/// `arc_swap::ArcSwap` that only hands out owned `Arc`s: the drain keeps one
/// across an `await`.
pub struct SnapshotSwap<T> {
    inner: arc_swap::ArcSwap<T>,
}

impl<T> SnapshotSwap<T> {
    pub fn new(val: T) -> Self {
        Self {
            inner: arc_swap::ArcSwap::from_pointee(val),
        }
    }

    #[inline]
    pub fn load(&self) -> Arc<T> {
        self.inner.load_full()
    }

    pub fn store(&self, val: T) {
        self.inner.store(Arc::new(val));
    }
}

// ── DrainNotification ──────────────────────────────────────────────────────

/// Modelled as an `Mpsc` with one producer: its `recv_async_send` future is
/// explicitly `Send`, that of the plain `Ring` runs into rust-lang/rust#100013
/// when a spawned task awaits it.
pub(in crate::shard) type NotifyRing =
    arbitro_kit::route::Mpsc<DrainNotification, 8192, arbitro_kit::NotifyWaiter>;
pub(in crate::shard) type NotifyProducer =
    arbitro_kit::route::MpscProducer<DrainNotification, 8192, arbitro_kit::NotifyWaiter>;
pub(in crate::shard) type NotifyConsumer =
    arbitro_kit::route::MpscConsumer<DrainNotification, 8192, arbitro_kit::NotifyWaiter>;

/// What one cycle gave to one binding. A message or two allocate nothing.
pub(in crate::shard) type Given = SmallVec<[DeliveredEntry; 2]>;

/// Drain → command worker, applied in the order it was sent.
pub(in crate::shard) enum DrainNotification {
    /// Given to a binding that will ack them.
    Delivered {
        binding_id: BindingId,
        consumer_id: ConsumerId,
        queue_id: QueueId,
        place: PlaceId,
        entries: Given,
    },
    /// Stepped over at `place`, a subject limit was in the way. Given later.
    Held { place: PlaceId, seq: u64 },
    /// `place` has nothing more to do with it.
    Done { place: PlaceId, seq: u64 },
    /// Its writer is gone, or took nothing for too long.
    ConnectionDead(ConnectionId),
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A4 defense-in-depth — decrementing below zero must clamp at 0,
    /// never wrap to ~u32::MAX (a wrapped counter makes
    /// `consumer_has_capacity` false forever, wedging the consumer and
    /// its whole queue group until restart).
    #[test]
    fn dec_inflight_saturates_at_zero() {
        let c = SharedCounters::new();
        c.inc_inflight(1, 2);
        c.dec_inflight(1, 2);
        // Extra decrement (double-ack) — must clamp, not wrap.
        c.dec_inflight(1, 2);
        assert_eq!(
            c.consumer_inflight(1),
            0,
            "underflow wrapped the consumer inflight counter"
        );
        assert!(c.consumer_has_capacity(1, 8));
        // Bulk variant clamps too.
        c.dec_inflight_bulk(1, 2, 5);
        assert_eq!(
            c.consumer_inflight(1),
            0,
            "bulk underflow wrapped the consumer inflight counter"
        );
        assert!(c.consumer_has_capacity(1, 8));
    }

    /// AUDIT R-03. A QueueId past the slice must not take the drain task
    /// down with it: the shard would stop delivering and nothing would say.
    #[test]
    fn queue_id_past_the_slots_does_not_panic() {
        let c = SharedCounters::new();
        let outcome = std::panic::catch_unwind(|| {
            c.inc_inflight(1, SLOT_COUNT as u32);
            c.dec_inflight(1, SLOT_COUNT as u32);
        });
        assert!(outcome.is_ok(), "QueueId {SLOT_COUNT} panicked the counters");
    }
}
