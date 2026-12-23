//! Tolerant journal — Segmented Log, Mmap-based zero-copy reads/writes.
//! Strictly follows Hardware Sympathy: Zero allocations on the hot path.

mod recovery;
mod sealing;
mod tombstones;

use memmap2::{Mmap, MmapMut};
use std::fs;
use std::path::PathBuf;

use self::sealing::Sealing;
use crate::durable_file::sync_dir;
use crate::index::{LogIndex, Record};
use crate::numbered::Numbered;
use crate::segment;
use crate::store::{
    Entry, EntryRef, FsyncPolicy, Keep, Store, StoreError, StoreInfo, StreamUsage,
};
use arbitro_engine_v2::common::{subject_matches, wire_hash_32};

/// The segment being written.
struct Active {
    map: MmapMut,
    /// The seq its files are named after.
    first_seq: u64,
    len: u32,
}

struct Sealed {
    map: Mmap,
    first_seq: u64,
}

pub struct TolerantStore {
    base_path: PathBuf,
    segment_bytes: u64,
    /// Numbered `sealed.next()`. `None` before `init` and after `shutdown`.
    active: Option<Active>,
    sealed: Numbered<Sealed>,
    /// The last one of them, until its files are complete.
    sealing: Option<Sealing>,
    index: LogIndex,
    /// FEAT-2: durability policy applied after append writes.
    fsync_policy: FsyncPolicy,
    /// Appends since the last explicit flush — used by `EveryNWrites`.
    writes_since_flush: u32,
}

/// Default size of a segment file.
const DEFAULT_SEGMENT_BYTES: u64 = 64 * 1024 * 1024;

const MAGIC: u8 = 0xAF;
/// On-disk header layout (hand-rolled little-endian, breaking change from 23 B):
/// [0]       MAGIC (1 B)
/// [1..3]    subj_len u16
/// [3..7]    payload_len u32
/// [7..15]   ts u64
/// [15..23]  seq u64
/// [23..27]  stream_id u32
/// [27]      flags u8
const HEADER_SIZE: usize = 28;
/// **B5 record CRC** — written immediately after `[subject || payload]`
/// and covers `[header bytes 0..27 || subject || payload]`. Recovery
/// re-computes and compares before adding the entry to the index; a
/// mismatch stops the scan at that record (treat the remainder of the
/// segment as truncated, same shape as a missing MAGIC byte).
/// Without this every tear leaves the recovery path open to silently
/// emit garbage `subj_len` / `payload_len` and panic the drain when
/// it tries to slice the mmap. crc32fast is the same hasher
/// `command_log.rs` uses, so the broker only depends on one CRC
/// implementation.
const RECORD_CRC_SIZE: usize = 4;

/// Bytes an entry takes in its segment.
#[inline]
fn record_size(entry: &EntryRef<'_>) -> u64 {
    (HEADER_SIZE + entry.subject.len() + entry.payload.len() + RECORD_CRC_SIZE) as u64
}

impl TolerantStore {
    pub fn new(base_path: PathBuf) -> Self {
        Self::with_segment_bytes(base_path, DEFAULT_SEGMENT_BYTES)
    }

    pub fn with_segment_bytes(base_path: PathBuf, segment_bytes: u64) -> Self {
        Self {
            base_path,
            segment_bytes,
            active: None,
            sealed: Numbered::default(),
            sealing: None,
            index: LogIndex::with_capacity(0),
            fsync_policy: FsyncPolicy::None,
            writes_since_flush: 0,
        }
    }

    /// FEAT-2: configure the fsync/msync policy applied after appends.
    pub fn set_fsync_policy(&mut self, policy: FsyncPolicy) {
        self.fsync_policy = policy;
    }

    fn rotate(&mut self) -> Result<(), StoreError> {
        let first_seq = self.index.next_seq();
        let path = segment::log_path(&self.base_path, first_seq);
        // Created before the old one is sealed: if it cannot be, the store
        // still has a segment to try again from.
        let map = segment::create_active(&path, self.segment_bytes)?;
        if self.fsync_policy != FsyncPolicy::None {
            sync_dir(&self.base_path)?;
        }
        self.seal_active()?;
        self.active = Some(Active {
            map,
            first_seq,
            len: 0,
        });
        Ok(())
    }

    /// Close the active segment. Its records stay readable.
    fn seal_active(&mut self) -> Result<(), StoreError> {
        if self.fsync_policy != FsyncPolicy::None {
            self.flush_active()?;
        }
        let Some(Active {
            map,
            first_seq,
            len,
        }) = self.active.take()
        else {
            return Ok(());
        };
        let map = map.make_read_only()?;
        self.sealed.push(Sealed { map, first_seq });
        // One at a time: publishers faster than the disk wait for it here.
        self.sealing = None;
        self.sealing = Some(Sealing::start(&self.base_path, first_seq, len));
        Ok(())
    }

    /// The active segment with room for `needed` more bytes.
    #[inline]
    fn make_room(&mut self, needed: u64) -> Result<(), StoreError> {
        match &self.active {
            Some(active) if u64::from(active.len) + needed <= self.segment_bytes => Ok(()),
            Some(_) => self.rotate(),
            None => Err(StoreError::Io(std::io::ErrorKind::NotConnected)),
        }
    }

    /// Append into the active segment. The caller made room for it.
    #[inline]
    fn write_record(&mut self, entry: &EntryRef<'_>, ts: u64) -> Result<u64, StoreError> {
        let Some(active) = self.active.as_mut() else {
            return Err(StoreError::Io(std::io::ErrorKind::NotConnected));
        };
        let seq = self.index.next_seq();
        let subj_len = entry.subject.len() as u16;
        let payload_len = entry.payload.len() as u32;
        let start = active.len as usize;
        let subject = start + HEADER_SIZE;
        let payload = subject + entry.subject.len();
        let end = payload + entry.payload.len();

        let map = &mut active.map[start..end + RECORD_CRC_SIZE];
        map[0] = MAGIC;
        map[1..3].copy_from_slice(&subj_len.to_le_bytes());
        map[3..7].copy_from_slice(&payload_len.to_le_bytes());
        map[7..15].copy_from_slice(&ts.to_le_bytes());
        map[15..23].copy_from_slice(&seq.to_le_bytes());
        map[23..27].copy_from_slice(&entry.stream_id.to_le_bytes());
        map[27] = entry.flags;
        map[HEADER_SIZE..payload - start].copy_from_slice(entry.subject);
        map[payload - start..end - start].copy_from_slice(entry.payload);
        let crc = crc32fast::hash(&map[..end - start]);
        map[end - start..].copy_from_slice(&crc.to_le_bytes());
        active.len = (end + RECORD_CRC_SIZE) as u32;

        self.index.push(Record {
            seq,
            ts,
            subj_len,
            payload_len,
            offset: subject as u32,
            segment: self.sealed.next(),
            subject_hash: wire_hash_32(entry.subject),
            stream_id: entry.stream_id,
            flags: entry.flags,
        });
        Ok(seq)
    }

    /// FEAT-2: apply the configured fsync policy after `writes` appends, the
    /// first one at seq `first`. Nothing the disk refused is kept.
    #[inline]
    fn flush_if_due(&mut self, first: u64, writes: usize) -> Result<(), StoreError> {
        self.writes_since_flush = self.writes_since_flush.saturating_add(writes as u32);
        let due = match self.fsync_policy {
            FsyncPolicy::None => false,
            FsyncPolicy::EveryWrite => true,
            FsyncPolicy::EveryNWrites(n) => n > 0 && self.writes_since_flush >= n,
        };
        if !due {
            return Ok(());
        }
        self.writes_since_flush = 0;
        let flushed = self.flush_active();
        if flushed.is_err() {
            self.bury_from(first);
        }
        flushed
    }

    fn flush_active(&self) -> Result<(), StoreError> {
        let flushed = self.active.as_ref().map_or(Ok(()), |active| active.map.flush());
        flushed.inspect_err(|e| tracing::error!(error = %e, "tolerant store: flush failed"))?;
        Ok(())
    }

    #[inline]
    fn segment(&self, number: u32) -> Option<&[u8]> {
        match self.sealed.get(number) {
            Some(sealed) => Some(&sealed.map),
            None => self.active.as_ref().map(|active| &active.map[..]),
        }
    }

    #[inline]
    fn view(&self, r: &Record) -> Result<Entry<'_>, StoreError> {
        let data = self.segment(r.segment).ok_or(StoreError::NotFound)?;
        let subject = r.offset as usize;
        let payload = subject + r.subj_len as usize;
        Ok(Entry {
            seq: r.seq,
            stream_id: r.stream_id,
            timestamp: r.ts,
            subject: &data[subject..payload],
            payload: &data[payload..payload + r.payload_len as usize],
            flags: r.flags,
        })
    }
}

impl Store for TolerantStore {
    fn init(&mut self) -> Result<(), StoreError> {
        fs::create_dir_all(&self.base_path)?;
        for first_seq in segment::list(&self.base_path)? {
            self.load_segment(first_seq)?;
        }
        self.rotate()
    }

    #[inline]
    fn check(&self, entry: &EntryRef<'_>) -> Result<(), StoreError> {
        if entry.subject.len() > u16::MAX as usize {
            return Err(StoreError::InvalidSubjectLength);
        }
        if record_size(entry) > self.segment_bytes {
            return Err(StoreError::EntryTooLarge);
        }
        Ok(())
    }

    fn append(&mut self, entry: EntryRef<'_>, timestamp: u64) -> Result<u64, StoreError> {
        self.check(&entry)?;
        self.make_room(record_size(&entry))?;
        let seq = self.write_record(&entry, timestamp)?;
        self.flush_if_due(seq, 1)?;
        Ok(seq)
    }

    fn append_batch(&mut self, entries: &[EntryRef<'_>], ts: u64) -> Result<u64, StoreError> {
        let mut total = 0;
        for entry in entries {
            self.check(entry)?;
            total += record_size(entry);
        }
        self.index.reserve(entries.len());
        let first = self.index.next_seq();
        // Usually the whole batch fits and one check does for all of it.
        let fits = self
            .active
            .as_ref()
            .is_some_and(|a| u64::from(a.len) + total <= self.segment_bytes);
        for entry in entries {
            let room = if fits { Ok(()) } else { self.make_room(record_size(entry)) };
            if let Err(e) = room.and_then(|()| self.write_record(entry, ts)) {
                self.bury_from(first);
                return Err(e);
            }
        }
        self.flush_if_due(first, entries.len())?;
        Ok(first)
    }

    fn read(&self, seq: u64) -> Result<Option<Entry<'_>>, StoreError> {
        self.index.get(seq).map(|r| self.view(r)).transpose()
    }

    fn read_range(&self, start: u64, end: u64) -> Result<Vec<Entry<'_>>, StoreError> {
        self.index.range(start, end).map(|r| self.view(r)).collect()
    }

    fn get(&self, seq: u64, f: &mut dyn FnMut(&Entry<'_>)) -> Result<bool, StoreError> {
        let Some(r) = self.index.get(seq) else {
            return Ok(false);
        };
        f(&self.view(r)?);
        Ok(true)
    }

    fn for_each(
        &self,
        start: u64,
        end: u64,
        f: &mut dyn FnMut(&Entry<'_>),
    ) -> Result<(), StoreError> {
        for r in self.index.range(start, end) {
            f(&self.view(r)?);
        }
        Ok(())
    }

    #[inline]
    fn seek(&self, seq: u64) -> Option<u64> {
        self.index.first_from(seq)
    }

    fn purge(&mut self) -> u64 {
        let count = self.index.info().messages;
        let mut files: Vec<u64> = self.sealed.iter().map(|(_, s)| s.first_seq).collect();
        files.extend(self.active.take().map(|a| a.first_seq));
        self.sealing = None;
        self.sealed.clear();
        self.index.clear();
        for first_seq in files {
            segment::remove(&self.base_path, first_seq);
        }
        if let Err(e) = self.rotate() {
            tracing::error!(error = %e, "tolerant store: no active segment after a purge — appends will fail");
        }
        count
    }

    fn drain(&mut self, stream_id: u32, subject: &[u8]) -> u64 {
        let mut seqs = self.index.stream_seqs(stream_id);
        if !subject.is_empty() {
            seqs.retain(|&seq| {
                let entry = self.index.get(seq).and_then(|r| self.view(r).ok());
                entry.is_some_and(|e| subject_matches(subject, e.subject))
            });
        }
        self.bury(&seqs)
    }

    fn tombstone(&mut self, seqs: &[u64]) -> u64 {
        self.bury(seqs)
    }

    fn trim_stream(&mut self, stream_id: u32, keep: &Keep, budget: u64) -> u64 {
        self.index.trim_stream(stream_id, keep, budget)
    }

    fn reclaim(&mut self) -> u64 {
        let active = self.sealed.next();
        let mut freed = 0;
        for number in self.index.dead_segments(active) {
            let first_seq = self.sealed.get(number).map(|sealed| sealed.first_seq);
            let busy = |sealing: &Sealing| first_seq.is_some_and(|seq| sealing.is_busy_with(seq));
            // Its turn comes with the next call.
            if self.sealing.as_ref().is_some_and(busy) {
                continue;
            }
            freed += self.index.drop_dead(number, |_| {});
            if let Some(Sealed { map, first_seq }) = self.sealed.remove(number) {
                drop(map);
                segment::remove(&self.base_path, first_seq);
            }
        }
        // The file stays: its pages are the kernel's to drop, the index is ours.
        if let Some(number) = self.index.sparse_segment(active) {
            freed += self.index.drop_dead(number, |_| {});
        }
        freed
    }

    fn shutdown(&mut self) -> Result<(), StoreError> {
        let sealed = self.seal_active();
        self.sealing = None;
        sealed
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
