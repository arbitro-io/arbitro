//! What each stream holds, kept by each store.
//!
//! A shard's store holds every stream on that shard, so its totals cannot
//! answer a per-stream quota, and finding a stream's oldest message would mean
//! walking its neighbours'.

use std::collections::VecDeque;

/// Live messages and their subject + payload bytes. "Live" excludes
/// tombstones: a purged or drained stream is empty again.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct StreamUsage {
    pub messages: u64,
    pub bytes: u64,
}

impl StreamUsage {
    #[inline]
    pub(crate) fn add(&mut self, bytes: u64) {
        self.messages += 1;
        self.bytes += bytes;
    }

    #[inline]
    pub(crate) fn sub(&mut self, bytes: u64) {
        self.messages = self.messages.saturating_sub(1);
        self.bytes = self.bytes.saturating_sub(bytes);
    }
}

#[derive(Default)]
struct Slot {
    usage: StreamUsage,
    /// Seqs in order. One that died out of order stays until it is the oldest.
    seqs: VecDeque<u64>,
}

/// Indexed by the broker's dense stream id — internal, never client-chosen.
#[derive(Default)]
pub(crate) struct StreamUsageTable {
    by_stream: Vec<Slot>,
    total: StreamUsage,
}

impl StreamUsageTable {
    #[inline]
    fn slot(&self, stream: u32) -> Option<&Slot> {
        self.by_stream.get(stream as usize)
    }

    #[inline]
    fn slot_mut(&mut self, stream: u32) -> Option<&mut Slot> {
        self.by_stream.get_mut(stream as usize)
    }

    #[inline]
    pub fn added(&mut self, stream: u32, seq: u64, bytes: u64) {
        let i = stream as usize;
        if i >= self.by_stream.len() {
            self.by_stream.resize_with(i + 1, Slot::default);
        }
        let slot = &mut self.by_stream[i];
        slot.usage.add(bytes);
        slot.seqs.push_back(seq);
        self.total.add(bytes);
    }

    #[inline]
    pub fn removed(&mut self, stream: u32, bytes: u64) {
        self.total.sub(bytes);
        if let Some(slot) = self.slot_mut(stream) {
            slot.usage.sub(bytes);
            if slot.usage.messages == 0 {
                *slot = Slot::default();
            }
        }
    }

    #[inline]
    pub fn get(&self, stream: u32) -> StreamUsage {
        self.slot(stream).map_or_else(StreamUsage::default, |s| s.usage)
    }

    #[inline]
    pub fn total(&self) -> StreamUsage {
        self.total
    }

    #[inline]
    pub fn oldest(&self, stream: u32) -> Option<u64> {
        self.slot(stream)?.seqs.front().copied()
    }

    #[inline]
    pub fn forget_oldest(&mut self, stream: u32) {
        if let Some(slot) = self.slot_mut(stream) {
            slot.seqs.pop_front();
        }
    }

    pub fn seqs(&self, stream: u32) -> Vec<u64> {
        self.slot(stream)
            .map_or_else(Vec::new, |s| s.seqs.iter().copied().collect())
    }

    /// Whether most seqs kept for a stream are dead: messages that died behind
    /// one that lives on.
    #[inline]
    pub fn is_stale(&self, stream: u32) -> bool {
        self.slot(stream)
            .is_some_and(|s| s.seqs.len() as u64 > 2 * s.usage.messages + STALE_SLACK)
    }

    pub fn set_seqs(&mut self, stream: u32, seqs: VecDeque<u64>) {
        if let Some(slot) = self.slot_mut(stream) {
            slot.seqs = seqs;
        }
    }
}

/// Dead seqs a stream may keep before it is worth cleaning up.
const STALE_SLACK: u64 = 1024;
