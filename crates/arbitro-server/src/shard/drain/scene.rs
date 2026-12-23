//! What a cycle works by and does not change.

use arbitro_store::{flags, Entry};

use crate::shard::shared::{DrainSnapshot, SharedCounters};
use crate::shard::worker::ActiveBinding;

#[derive(Clone, Copy)]
pub(in crate::shard) struct Scene<'a> {
    pub snap: &'a DrainSnapshot,
    pub counters: &'a SharedCounters,
    /// By the clock that stamps messages on publish.
    pub now_ms: u64,
    /// Tells one giving of a message from the next.
    pub round: u32,
}

impl<'a> Scene<'a> {
    #[inline]
    pub(super) fn binding(&self, idx: u32) -> Option<&'a ActiveBinding> {
        // `BINDING_IDX_UNBOUND` is past any slice.
        self.snap.bindings.get(idx as usize)
    }

    #[inline]
    pub(super) fn birth_of(&self, stream: usize) -> u64 {
        let births = &self.snap.stream_created_at_seq;
        births.get(stream).copied().unwrap_or(0)
    }

    /// Is it still a message of its stream?
    #[inline]
    pub(super) fn is_live(&self, entry: &Entry<'_>) -> bool {
        let stream = entry.stream_id as usize;
        let max_age = self.snap.stream_max_age_ms.get(stream).copied().unwrap_or(0);
        // It may be waiting for the retention sweep.
        let expired = max_age > 0
            && entry.timestamp > 0
            && entry.timestamp.saturating_add(max_age) <= self.now_ms;
        // Below the birth: of a deleted stream that had this id.
        entry.flags & flags::TOMBSTONE == 0 && !expired && entry.seq >= self.birth_of(stream)
    }

    /// Not paused, and with credit for one more.
    #[inline]
    pub(super) fn has_window(&self, b: &ActiveBinding) -> bool {
        let consumer = b.consumer_id.raw();
        let credit = || self.counters.consumer_has_capacity(consumer, b.max_inflight);
        !self.counters.is_paused(consumer) && (b.fire_and_forget || credit())
    }
}
