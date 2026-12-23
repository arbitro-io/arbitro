//! ConsumerSubjects — per-consumer subject inflight tracker.
//!
//! Owned by the drain and mutated nowhere else. The command worker sends
//! decrements as `DrainEvent::Credit` through the drain-event ring
//! (`drain_events.rs`), so the hot path needs neither atomics nor locks.
//!
//! Subject hashes are `wire_hash_32` outputs — fixed-seed, of subjects a
//! publisher chooses — so the map rehashes them with a per-process seed:
//! used as-is, crafted subjects could all land in one bucket.

use arbitro_common::foldhash::fast::RandomState;
use arbitro_engine_v2::types::ConsumerId;
use std::collections::HashMap;

/// Per-consumer subject inflight counters.
///
/// Two invariants:
/// 1. Entries are removed when their count reaches 0 (bounded by
///    working-set, not lifetime).
/// 2. `total` is the sum of all entry counts (kept in lockstep with
///    every inc/dec/clear for O(1) reads).
#[derive(Default)]
pub struct ConsumerSubjects {
    inflight: HashMap<u32, InFlight, RandomState>,
    total: u32,
}

/// Of one subject.
struct InFlight {
    count: u32,
    /// How many this consumer may have. `u32::MAX` = as many as it wants.
    max: u32,
}

impl ConsumerSubjects {
    pub fn new() -> Self {
        Self::default()
    }

    /// True if this subject has capacity for one more delivery under
    /// `max`. Missing key = 0 inflight = always has capacity.
    #[inline]
    pub fn can(&self, hash: u32, max: u32) -> bool {
        self.get(hash) < max
    }

    /// Has it as many of this subject as it may?
    #[inline]
    pub fn is_full(&self, hash: u32) -> bool {
        self.inflight.get(&hash).is_some_and(|s| s.count >= s.max)
    }

    /// Current inflight count for `hash`. 0 if not tracked.
    #[inline]
    pub fn get(&self, hash: u32) -> u32 {
        self.inflight.get(&hash).map_or(0, |s| s.count)
    }

    /// Total inflight across all subjects for this consumer.
    #[inline]
    pub fn total(&self) -> u32 {
        self.total
    }

    /// Number of distinct subjects currently tracked. O(1).
    #[inline]
    pub fn distinct_subjects(&self) -> usize {
        self.inflight.len()
    }

    /// Increment the count of a subject it may have `max` of. Returns the new
    /// count.
    #[inline]
    pub fn inc(&mut self, hash: u32, max: u32) -> u32 {
        let entry = self.inflight.entry(hash).or_insert(InFlight { count: 0, max });
        entry.count += 1;
        self.total += 1;
        entry.count
    }

    /// Decrement subject count by 1. Removes the entry on 0. Returns the
    /// new count (0 if the entry was missing).
    #[inline]
    pub fn dec(&mut self, hash: u32) -> u32 {
        let Some(entry) = self.inflight.get_mut(&hash) else {
            return 0;
        };
        if entry.count == 0 {
            return 0;
        }
        entry.count -= 1;
        self.total -= 1;
        let new = entry.count;
        if new == 0 {
            self.inflight.remove(&hash);
        }
        new
    }

    /// Drop all tracked subjects for this consumer.
    pub fn clear(&mut self) {
        self.inflight.clear();
        self.total = 0;
    }
}

/// `ConsumerSubjects` of every consumer the drain gave something to, indexed
/// by `ConsumerId`.
#[derive(Default)]
pub(in crate::shard) struct SubjectCounts {
    by_consumer: Vec<Option<ConsumerSubjects>>,
}

impl SubjectCounts {
    #[inline]
    pub(in crate::shard) fn can(&self, consumer: ConsumerId, hash: u32, max: u32) -> bool {
        match self.by_consumer.get(consumer.raw() as usize) {
            Some(Some(subjects)) => subjects.can(hash, max),
            _ => max > 0,
        }
    }

    #[inline]
    pub(in crate::shard) fn is_full(&self, consumer: ConsumerId, hash: u32) -> bool {
        let subjects = self.by_consumer.get(consumer.raw() as usize);
        subjects.is_some_and(|s| s.as_ref().is_some_and(|s| s.is_full(hash)))
    }

    #[inline]
    pub(in crate::shard) fn inc(&mut self, consumer: ConsumerId, hash: u32, max: u32) {
        let i = consumer.raw() as usize;
        if i >= self.by_consumer.len() {
            self.by_consumer.resize_with(i + 1, || None);
        }
        self.by_consumer[i]
            .get_or_insert_with(ConsumerSubjects::new)
            .inc(hash, max);
    }

    #[inline]
    pub(in crate::shard) fn dec(&mut self, consumer: ConsumerId, hash: u32) {
        if let Some(Some(subjects)) = self.by_consumer.get_mut(consumer.raw() as usize) {
            subjects.dec(hash);
        }
    }

    pub(in crate::shard) fn forget(&mut self, consumer: ConsumerId) {
        if let Some(slot) = self.by_consumer.get_mut(consumer.raw() as usize) {
            *slot = None;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fresh_state_is_zero() {
        let s = ConsumerSubjects::new();
        assert_eq!(s.total(), 0);
        assert_eq!(s.distinct_subjects(), 0);
        assert_eq!(s.get(0xBEEF), 0);
        assert!(s.can(0xBEEF, 1));
    }

    #[test]
    fn inc_increments_and_totals() {
        let mut s = ConsumerSubjects::new();
        assert_eq!(s.inc(0xBEEF, u32::MAX), 1);
        assert_eq!(s.inc(0xBEEF, u32::MAX), 2);
        assert_eq!(s.inc(0xDEAD, u32::MAX), 1);
        assert_eq!(s.get(0xBEEF), 2);
        assert_eq!(s.get(0xDEAD), 1);
        assert_eq!(s.total(), 3);
        assert_eq!(s.distinct_subjects(), 2);
    }

    #[test]
    fn dec_decrements_and_removes_on_zero() {
        let mut s = ConsumerSubjects::new();
        s.inc(0xBEEF, u32::MAX);
        s.inc(0xBEEF, u32::MAX);
        assert_eq!(s.dec(0xBEEF), 1);
        assert_eq!(s.total(), 1);
        assert_eq!(s.distinct_subjects(), 1);
        assert_eq!(s.dec(0xBEEF), 0);
        assert_eq!(s.total(), 0);
        assert_eq!(s.distinct_subjects(), 0, "entry must be removed at zero");
    }

    #[test]
    fn dec_on_missing_is_noop() {
        let mut s = ConsumerSubjects::new();
        assert_eq!(s.dec(0xBEEF), 0);
        assert_eq!(s.total(), 0);
    }

    #[test]
    fn can_respects_max() {
        let mut s = ConsumerSubjects::new();
        assert!(s.can(0xBEEF, 1));
        s.inc(0xBEEF, 2);
        assert!(!s.can(0xBEEF, 1));
        assert!(s.can(0xBEEF, 2) && !s.is_full(0xBEEF));
        s.inc(0xBEEF, 2);
        assert!(s.is_full(0xBEEF) && !s.is_full(0xDEAD));
    }

    #[test]
    fn clear_resets_state() {
        let mut s = ConsumerSubjects::new();
        s.inc(0x1, u32::MAX);
        s.inc(0x2, u32::MAX);
        s.clear();
        assert_eq!(s.total(), 0);
        assert_eq!(s.distinct_subjects(), 0);
    }

    #[test]
    fn a_recycled_consumer_id_starts_from_zero() {
        let mut counts = SubjectCounts::default();
        let id = ConsumerId(3);
        counts.inc(id, 7, 1);
        assert!(!counts.can(id, 7, 1) && counts.can(ConsumerId(9), 7, 1));
        assert!(counts.is_full(id, 7) && !counts.is_full(ConsumerId(9), 7));
        counts.forget(id);
        assert!(counts.can(id, 7, 1) && !counts.is_full(id, 7));
        counts.dec(id, 7);
    }
}
