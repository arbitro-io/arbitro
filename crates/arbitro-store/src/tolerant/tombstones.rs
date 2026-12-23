//! Tombstones on disk: how a message marked dead stays dead after a restart.
//!
//! In the active segment the flag is patched into the record. A sealed segment
//! is read-only, so its dead seqs are appended to a `.tombstones` sidecar
//! (u64 LE each) and applied when the segment is loaded.

use std::fs;
use std::io::Write;

use super::{TolerantStore, HEADER_SIZE, RECORD_CRC_SIZE};
use crate::crc::crc32;
use crate::index::Record;
use crate::segment;
use crate::store::{flags::TOMBSTONE, FsyncPolicy};

impl TolerantStore {
    /// Mark the live messages among `seqs` (ascending) dead and persist it,
    /// with one write per sealed segment touched. Returns how many died.
    pub(super) fn bury(&mut self, seqs: &[u64]) -> u64 {
        let active = self.sealed.next();
        let mut count = 0;
        let mut patched = false;
        let mut segment = active;
        let mut sidecar = Vec::new();
        for &seq in seqs {
            let Some(r) = self.index.bury(seq) else {
                continue;
            };
            count += 1;
            if r.segment == active {
                self.patch_flags(&r);
                patched = true;
                continue;
            }
            if r.segment != segment {
                self.append_tombstones(segment, &mut sidecar);
                segment = r.segment;
            }
            sidecar.extend_from_slice(&seq.to_le_bytes());
        }
        self.append_tombstones(segment, &mut sidecar);
        if patched && self.fsync_policy != FsyncPolicy::None {
            // Said in the log. They are dead until the next start.
            let _ = self.flush_active();
        }
        count
    }

    /// Bury everything from `seq` on: a batch that could not be completed.
    #[cold]
    pub(super) fn bury_from(&mut self, seq: u64) {
        let seqs: Vec<u64> = (seq..self.index.next_seq()).collect();
        self.bury(&seqs);
    }

    /// Rewrite a record's flag byte, the header's last, and its CRC in place.
    fn patch_flags(&mut self, r: &Record) {
        let Some(active) = self.active.as_mut() else {
            return;
        };
        let subject = r.offset as usize;
        let end = subject + r.data_bytes() as usize;
        active.map[subject - 1] = r.flags;
        let crc = crc32(&active.map[subject - HEADER_SIZE..end]);
        active.map[end..end + RECORD_CRC_SIZE].copy_from_slice(&crc.to_le_bytes());
    }

    fn append_tombstones(&self, number: u32, seqs: &mut Vec<u8>) {
        let Some(sealed) = self.sealed.get(number).filter(|_| !seqs.is_empty()) else {
            return;
        };
        let path = segment::tombstones_path(&self.base_path, sealed.first_seq);
        let written = fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)
            .and_then(|mut file| {
                file.write_all(seqs)?;
                match self.fsync_policy {
                    FsyncPolicy::None => Ok(()),
                    _ => file.sync_data(),
                }
            });
        if let Err(e) = written {
            tracing::error!(error = %e, path = %path.display(), "tolerant store: tombstones not saved — a restart brings these messages back");
        }
        seqs.clear();
    }

    pub(super) fn apply_tombstones(&self, first_seq: u64, records: &mut [Record]) {
        let Ok(bytes) = fs::read(segment::tombstones_path(&self.base_path, first_seq)) else {
            return;
        };
        // A torn last append leaves a partial seq: the whole ones still count.
        for seq in bytes.chunks_exact(8) {
            let seq = u64::from_le_bytes(seq.try_into().unwrap());
            if let Ok(i) = records.binary_search_by_key(&seq, |r| r.seq) {
                records[i].flags |= TOMBSTONE;
            }
        }
    }
}
