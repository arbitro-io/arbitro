//! What a store reads back at boot, and the sidecar index that spares it from
//! scanning every byte of a sealed segment.

use std::fs;

use memmap2::Mmap;

use super::{Sealed, TolerantStore, HEADER_SIZE, MAGIC, RECORD_CRC_SIZE};
use crate::index::Record;
use crate::segment;
use crate::store::StoreError;
use arbitro_engine_v2::common::wire_hash_32;

/// One record in a `.idx` sidecar, every field little-endian.
const IDX_RECORD: usize = 8 + 8 + 2 + 4 + 4 + 4 + 4 + 1;

impl Record {
    /// Where the record ends in its segment, CRC included.
    fn end(&self) -> usize {
        self.offset as usize + self.data_bytes() as usize + RECORD_CRC_SIZE
    }
}

impl TolerantStore {
    /// Index one segment left by an earlier run. It stays sealed: appends go
    /// to a new one.
    pub(super) fn load_segment(&mut self, first_seq: u64) -> Result<(), StoreError> {
        // An empty segment still says where the sequence had got to.
        self.index.advance_next_seq(first_seq);
        let file = fs::File::open(segment::log_path(&self.base_path, first_seq))?;
        if file.metadata()?.len() < HEADER_SIZE as u64 {
            return Ok(());
        }
        let map = unsafe { Mmap::map(&file)? };
        let number = self.sealed.next();

        // The sidecar is only written on a clean seal, but the data file may
        // hold confirmed records past it (unclean restart over the same
        // directory): the scan goes on from where the sidecar ends.
        let mut records = self.read_idx_sidecar(first_seq, number);
        records.truncate(records.partition_point(|r| r.end() <= map.len()));
        let mut offset = records.last().map_or(0, Record::end);
        while let Some(record) = scan_record(&map, offset, number) {
            offset = record.end();
            records.push(record);
        }
        if map.get(offset) == Some(&MAGIC) {
            tracing::warn!(segment = first_seq, offset, "tolerant store: a record is damaged — it and what follows it in its segment are lost");
        }
        if records.is_empty() {
            return Ok(());
        }
        self.apply_tombstones(first_seq, &mut records);
        for record in records {
            self.index.push(record);
        }
        self.sealed.push(Sealed { map, first_seq });
        Ok(())
    }

    /// FEAT-6: write a just-sealed segment's records as a flat sidecar, so the
    /// next boot does not scan and checksum it.
    pub(super) fn write_idx_sidecar(&self, number: u32, first_seq: u64) {
        let mut buf = Vec::new();
        for r in self.index.in_segment(number) {
            buf.extend_from_slice(&r.seq.to_le_bytes());
            buf.extend_from_slice(&r.ts.to_le_bytes());
            buf.extend_from_slice(&r.subj_len.to_le_bytes());
            buf.extend_from_slice(&r.payload_len.to_le_bytes());
            buf.extend_from_slice(&r.offset.to_le_bytes());
            buf.extend_from_slice(&r.subject_hash.to_le_bytes());
            buf.extend_from_slice(&r.stream_id.to_le_bytes());
            buf.push(r.flags);
        }
        if buf.is_empty() {
            return;
        }
        let path = segment::idx_path(&self.base_path, first_seq);
        if let Err(e) = fs::write(&path, &buf) {
            tracing::warn!(error = %e, path = %path.display(), "tolerant store: failed to write .idx sidecar");
        }
    }

    /// Empty when there is none or it is malformed: the scan covers it.
    fn read_idx_sidecar(&self, first_seq: u64, number: u32) -> Vec<Record> {
        let Ok(bytes) = fs::read(segment::idx_path(&self.base_path, first_seq)) else {
            return Vec::new();
        };
        if bytes.len() % IDX_RECORD != 0 {
            return Vec::new();
        }
        bytes
            .chunks_exact(IDX_RECORD)
            .map(|b| Record {
                seq: u64::from_le_bytes(b[0..8].try_into().unwrap()),
                ts: u64::from_le_bytes(b[8..16].try_into().unwrap()),
                subj_len: u16::from_le_bytes(b[16..18].try_into().unwrap()),
                payload_len: u32::from_le_bytes(b[18..22].try_into().unwrap()),
                offset: u32::from_le_bytes(b[22..26].try_into().unwrap()),
                segment: number,
                subject_hash: u32::from_le_bytes(b[26..30].try_into().unwrap()),
                stream_id: u32::from_le_bytes(b[30..34].try_into().unwrap()),
                flags: b[34],
            })
            .collect()
    }
}

/// The record at `offset`, or `None` where valid data ends: no magic byte, a
/// length past the end, or a checksum that does not match (a torn write).
fn scan_record(map: &[u8], offset: usize, number: u32) -> Option<Record> {
    let h = map.get(offset..offset + HEADER_SIZE)?;
    if h[0] != MAGIC {
        return None;
    }
    let subject = offset + HEADER_SIZE;
    let record = Record {
        seq: u64::from_le_bytes(h[15..23].try_into().unwrap()),
        ts: u64::from_le_bytes(h[7..15].try_into().unwrap()),
        subj_len: u16::from_le_bytes([h[1], h[2]]),
        payload_len: u32::from_le_bytes(h[3..7].try_into().unwrap()),
        offset: subject as u32,
        segment: number,
        subject_hash: 0,
        stream_id: u32::from_le_bytes(h[23..27].try_into().unwrap()),
        flags: h[27],
    };
    let crc_at = subject + record.data_bytes() as usize;
    let crc = map.get(crc_at..crc_at + RECORD_CRC_SIZE)?;
    if crc32fast::hash(&map[offset..crc_at]).to_le_bytes() != crc {
        return None;
    }
    let subject = &map[subject..subject + record.subj_len as usize];
    Some(Record {
        subject_hash: wire_hash_32(subject),
        ..record
    })
}
