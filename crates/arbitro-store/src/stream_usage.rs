//! Live messages and bytes per stream, kept by each store.
//!
//! A shard's store holds every stream on that shard, so its totals cannot
//! answer a per-stream quota. "Live" excludes tombstones: a purged or
//! drained stream is empty again.

use std::collections::HashMap;

/// A stream's live messages and their subject + payload bytes.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct StreamUsage {
    pub messages: u64,
    pub bytes: u64,
}

/// Keyed by the broker's dense stream id — internal, never client-chosen.
#[derive(Default)]
pub(crate) struct StreamUsageTable {
    by_stream: HashMap<u32, StreamUsage, foldhash::fast::FixedState>,
}

impl StreamUsageTable {
    #[inline]
    pub(crate) fn added(&mut self, stream: u32, bytes: u64) {
        let u = self.by_stream.entry(stream).or_default();
        u.messages += 1;
        u.bytes += bytes;
    }

    /// An entry left the live set (tombstoned, truncated or drained).
    #[inline]
    pub(crate) fn removed(&mut self, stream: u32, bytes: u64) {
        if let Some(u) = self.by_stream.get_mut(&stream) {
            u.messages = u.messages.saturating_sub(1);
            u.bytes = u.bytes.saturating_sub(bytes);
            if u.messages == 0 {
                self.by_stream.remove(&stream);
            }
        }
    }

    #[inline]
    pub(crate) fn get(&self, stream: u32) -> StreamUsage {
        self.by_stream.get(&stream).copied().unwrap_or_default()
    }

    pub(crate) fn clear(&mut self) {
        self.by_stream.clear();
    }

    pub(crate) fn clear_stream(&mut self, stream: u32) {
        self.by_stream.remove(&stream);
    }
}
