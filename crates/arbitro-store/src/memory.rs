//! In-memory journal — segmented, append-only, backed by **anonymous mmap**.
//!
//! Each segment is an anonymous `MmapMut` of a fixed size. When the active one
//! fills up it is sealed and a fresh one is mapped. This avoids the realloc
//! chain of a single growing `Vec<u8>` and gives freed memory back to the OS.
//! `TolerantStore` is the same shape over real files.

use crate::index::{LogIndex, Record};
use crate::numbered::Numbered;
use crate::store::{Entry, EntryRef, Keep, Store, StoreError, StoreInfo, StreamUsage};
use arbitro_engine_v2::common::{subject_matches, wire_hash_32};
use memmap2::{MmapMut, MmapOptions};

/// Default capacity per segment. Chosen as a balance between
/// per-segment overhead and per-store footprint for workloads that
/// do not use `with_capacity`.
pub const DEFAULT_SEGMENT_SIZE: usize = 16 * 1024 * 1024;

/// Minimum sensible segment size (no point going below a page).
const MIN_SEGMENT_SIZE: usize = 4 * 1024;

struct Segment {
    data: MmapMut,
    /// Bytes written. What lies past it is never read.
    len: usize,
}

impl Segment {
    fn new(size: usize) -> Result<Self, StoreError> {
        let data = MmapOptions::new().len(size).map_anon()?;
        Ok(Self { data, len: 0 })
    }

    #[inline]
    fn used(&self) -> &[u8] {
        &self.data[..self.len]
    }

    /// Copy `parts` in one after the other. The caller checked they fit.
    #[inline]
    fn write(&mut self, parts: [&[u8]; 2]) -> u32 {
        let offset = self.len as u32;
        for part in parts {
            self.data[self.len..self.len + part.len()].copy_from_slice(part);
            self.len += part.len();
        }
        offset
    }
}

pub struct MemoryStore {
    /// Numbered `sealed.next()`.
    active: Segment,
    sealed: Numbered<Segment>,
    index: LogIndex,
    segment_size: usize,
}

impl Default for MemoryStore {
    fn default() -> Self {
        Self::new()
    }
}

impl MemoryStore {
    /// Create a store with `DEFAULT_SEGMENT_SIZE` (16 MB) per segment
    /// and a small default index capacity.
    pub fn new() -> Self {
        Self::with_capacity(DEFAULT_SEGMENT_SIZE, 1024)
    }

    /// Construct with an explicit minimum data capacity and index capacity.
    /// The actual `segment_size` is `max(data_cap, DEFAULT_SEGMENT_SIZE)`
    /// so that for small expected workloads a single segment suffices
    /// (avoiding rotation overhead) while huge workloads get a larger
    /// backing segment.
    pub fn with_capacity(data_cap: usize, index_cap: usize) -> Self {
        Self::with_segment_size(data_cap.max(DEFAULT_SEGMENT_SIZE), index_cap)
    }

    /// Explicit segment size — useful for tests or when the caller knows
    /// the optimal per-segment budget.
    ///
    /// # Panics
    /// If the first segment cannot be mapped: out of memory at startup.
    pub fn with_segment_size(segment_size: usize, index_cap: usize) -> Self {
        let segment_size = segment_size.max(MIN_SEGMENT_SIZE);
        Self {
            active: Segment::new(segment_size).expect("MemoryStore: anonymous mmap failed"),
            sealed: Numbered::default(),
            index: LogIndex::with_capacity(index_cap),
            segment_size,
        }
    }

    #[inline(never)]
    fn rotate(&mut self) -> Result<(), StoreError> {
        let fresh = Segment::new(self.segment_size)?;
        self.sealed.push(std::mem::replace(&mut self.active, fresh));
        Ok(())
    }

    #[inline]
    fn segment(&self, number: u32) -> &[u8] {
        match self.sealed.get(number) {
            Some(sealed) => sealed.used(),
            None => self.active.used(),
        }
    }

    #[inline]
    fn view(&self, r: &Record) -> Entry<'_> {
        entry_in(self.segment(r.segment), r)
    }

    /// Reject what can never be stored, before anything is.
    #[inline]
    fn check(&self, entry: &EntryRef<'_>) -> Result<(), StoreError> {
        if entry.subject.len() > u16::MAX as usize {
            return Err(StoreError::InvalidSubjectLength);
        }
        if entry.subject.len() + entry.payload.len() > self.segment_size {
            return Err(StoreError::EntryTooLarge);
        }
        Ok(())
    }

    #[inline]
    fn push_entry(&mut self, entry: &EntryRef<'_>, ts: u64) -> Result<u64, StoreError> {
        if self.active.len + entry.subject.len() + entry.payload.len() > self.segment_size {
            self.rotate()?;
        }
        let seq = self.index.next_seq();
        let offset = self.active.write([entry.subject, entry.payload]);
        self.index.push(Record {
            seq,
            ts,
            subj_len: entry.subject.len() as u16,
            payload_len: entry.payload.len() as u32,
            offset,
            segment: self.sealed.next(),
            subject_hash: wire_hash_32(entry.subject),
            stream_id: entry.stream_id,
            flags: entry.flags,
        });
        Ok(seq)
    }

    /// Rewrite a sparse segment into one that only holds what is live.
    fn shrink(&mut self, number: u32) -> u64 {
        let live = self.index.live_bytes(number) as usize;
        let Some(old) = self.sealed.get_mut(number) else {
            return 0;
        };
        let Ok(mut fresh) = Segment::new(live.max(1)) else {
            return 0; // No memory for the smaller copy: keep the large one.
        };
        let dropped = self.index.drop_dead(number, |r| {
            let bytes = entry_in(old.used(), r);
            r.offset = fresh.write([bytes.subject, bytes.payload]);
        });
        *old = fresh;
        dropped
    }
}

#[inline]
fn entry_in<'a>(segment: &'a [u8], r: &Record) -> Entry<'a> {
    let start = r.offset as usize;
    let payload = start + r.subj_len as usize;
    Entry {
        seq: r.seq,
        stream_id: r.stream_id,
        timestamp: r.ts,
        subject: &segment[start..payload],
        payload: &segment[payload..payload + r.payload_len as usize],
        flags: r.flags,
    }
}

impl Store for MemoryStore {
    #[inline]
    fn append(&mut self, entry: EntryRef<'_>, timestamp: u64) -> Result<u64, StoreError> {
        self.check(&entry)?;
        self.push_entry(&entry, timestamp)
    }

    #[inline]
    fn append_batch(
        &mut self,
        entries: &[EntryRef<'_>],
        timestamp: u64,
    ) -> Result<u64, StoreError> {
        for entry in entries {
            self.check(entry)?;
        }
        self.index.reserve(entries.len());
        let first = self.index.next_seq();
        for entry in entries {
            if let Err(e) = self.push_entry(entry, timestamp) {
                self.index.bury_from(first);
                return Err(e);
            }
        }
        Ok(first)
    }

    #[inline]
    fn read(&self, seq: u64) -> Result<Option<Entry<'_>>, StoreError> {
        Ok(self.index.get(seq).map(|r| self.view(r)))
    }

    fn read_range(&self, start: u64, end: u64) -> Result<Vec<Entry<'_>>, StoreError> {
        Ok(self.index.range(start, end).map(|r| self.view(r)).collect())
    }

    #[inline]
    fn get(&self, seq: u64, f: &mut dyn FnMut(&Entry<'_>)) -> Result<bool, StoreError> {
        let record = self.index.get(seq);
        if let Some(r) = record {
            f(&self.view(r));
        }
        Ok(record.is_some())
    }

    fn for_each(
        &self,
        start: u64,
        end: u64,
        f: &mut dyn FnMut(&Entry<'_>),
    ) -> Result<(), StoreError> {
        for r in self.index.range(start, end) {
            f(&self.view(r));
        }
        Ok(())
    }

    #[inline]
    fn seek(&self, seq: u64) -> Option<u64> {
        self.index.first_from(seq)
    }

    fn purge(&mut self) -> u64 {
        let count = self.index.info().messages;
        self.index.clear();
        self.sealed.clear();
        self.active.len = 0;
        count
    }

    fn drain(&mut self, stream_id: u32, subject: &[u8]) -> u64 {
        let mut seqs = self.index.stream_seqs(stream_id);
        if !subject.is_empty() {
            seqs.retain(|&seq| {
                self.index
                    .get(seq)
                    .is_some_and(|r| subject_matches(subject, self.view(r).subject))
            });
        }
        self.tombstone(&seqs)
    }

    fn tombstone(&mut self, seqs: &[u64]) -> u64 {
        let died = seqs.iter().filter(|&&seq| self.index.bury(seq).is_some());
        died.count() as u64
    }

    fn trim_stream(&mut self, stream_id: u32, keep: &Keep, budget: u64) -> u64 {
        self.index.trim_stream(stream_id, keep, budget)
    }

    fn reclaim(&mut self) -> u64 {
        let active = self.sealed.next();
        let mut freed = 0;
        for segment in self.index.dead_segments(active) {
            freed += self.index.drop_dead(segment, |_| {});
            self.sealed.remove(segment);
        }
        // One copy per call: the shard waits on this lock.
        if let Some(segment) = self.index.sparse_segment(active) {
            freed += self.shrink(segment);
        }
        freed
    }

    fn skip_to(&mut self, seq: u64) {
        self.index.advance_next_seq(seq);
    }

    fn info(&self) -> StoreInfo {
        self.index.info()
    }

    #[inline]
    fn stream_usage(&self, stream_id: u32) -> StreamUsage {
        self.index.stream_usage(stream_id)
    }
}

#[cfg(test)]
mod tests;
