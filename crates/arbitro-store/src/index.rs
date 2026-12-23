//! The index both stores keep: where each record lives, which are live, and
//! which segments no longer hold anything live.
//!
//! Records are ordered by seq. Seqs are consecutive until `drop_dead` removes
//! records from the middle; from then on a lookup may need a binary search.

use std::collections::VecDeque;

use crate::numbered::Numbered;
use crate::store::{flags::TOMBSTONE, Keep, StoreInfo, StreamUsage};
use crate::stream_usage::StreamUsageTable;

/// One stored message, without its bytes.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Record {
    pub seq: u64,
    pub ts: u64,
    pub subj_len: u16,
    pub payload_len: u32,
    /// Where the subject starts inside its segment.
    pub offset: u32,
    pub segment: u32,
    pub subject_hash: u32,
    pub stream_id: u32,
    pub flags: u8,
}

impl Record {
    #[inline]
    pub fn is_live(&self) -> bool {
        self.flags & TOMBSTONE == 0
    }

    /// Subject + payload, what a quota counts.
    #[inline]
    pub fn data_bytes(&self) -> u64 {
        u64::from(self.subj_len) + u64::from(self.payload_len)
    }
}

/// How many records a segment holds, and how much of it is live.
#[derive(Debug, Clone, Copy, Default)]
struct SegmentCount {
    records: u64,
    live: StreamUsage,
}

pub(crate) struct LogIndex {
    records: VecDeque<Record>,
    next_seq: u64,
    streams: StreamUsageTable,
    segments: Numbered<SegmentCount>,
}

impl LogIndex {
    pub fn with_capacity(records: usize) -> Self {
        Self {
            records: VecDeque::with_capacity(records),
            next_seq: 1,
            streams: StreamUsageTable::default(),
            segments: Numbered::default(),
        }
    }

    #[inline]
    pub fn next_seq(&self) -> u64 {
        self.next_seq
    }

    /// Never goes back: cursors and ack floors outlive the messages.
    pub fn advance_next_seq(&mut self, to: u64) {
        self.next_seq = self.next_seq.max(to);
    }

    pub fn reserve(&mut self, records: usize) {
        self.records.reserve(records);
    }

    #[inline]
    pub fn push(&mut self, r: Record) {
        let count = self.segments.get_or_default(r.segment);
        count.records += 1;
        if r.is_live() {
            let bytes = r.data_bytes();
            count.live.add(bytes);
            self.streams.added(r.stream_id, r.seq, bytes);
        }
        self.next_seq = r.seq + 1;
        self.records.push_back(r);
    }

    #[inline]
    pub fn get(&self, seq: u64) -> Option<&Record> {
        self.position(seq).map(|i| &self.records[i])
    }

    #[inline]
    fn position(&self, seq: u64) -> Option<usize> {
        let i = self.lower_bound(seq);
        (self.records.get(i)?.seq == seq).then_some(i)
    }

    /// Index of the first record at or past `seq`.
    #[inline]
    fn lower_bound(&self, seq: u64) -> usize {
        let Some(first) = self.records.front() else {
            return 0;
        };
        let guess = seq.saturating_sub(first.seq) as usize;
        match self.records.get(guess) {
            Some(r) if r.seq == seq => guess,
            _ if seq <= first.seq => 0,
            _ if seq >= self.next_seq => self.records.len(),
            _ => self.records.partition_point(|r| r.seq < seq),
        }
    }

    /// Records with `start <= seq < end`, dead ones included.
    #[inline]
    pub fn range(&self, start: u64, end: u64) -> impl Iterator<Item = &Record> {
        let end = self.lower_bound(end);
        self.records.range(self.lower_bound(start).min(end)..end)
    }

    #[inline]
    pub fn first_from(&self, seq: u64) -> Option<u64> {
        self.records.get(self.lower_bound(seq)).map(|r| r.seq)
    }

    /// Bury everything from `seq` on: a batch that could not be completed.
    #[cold]
    pub fn bury_from(&mut self, seq: u64) {
        for seq in seq..self.next_seq {
            self.bury(seq);
        }
    }

    pub fn in_segment(&self, segment: u32) -> impl Iterator<Item = &Record> {
        self.records.range(self.segment_span(segment))
    }

    fn segment_span(&self, segment: u32) -> std::ops::Range<usize> {
        let start = self.records.partition_point(|r| r.segment < segment);
        start..self.records.partition_point(|r| r.segment <= segment)
    }

    pub fn info(&self) -> StoreInfo {
        let live = self.streams.total();
        StoreInfo {
            messages: live.messages,
            bytes: live.bytes,
            first_seq: self.records.front().map_or(self.next_seq, |r| r.seq),
            last_seq: self.next_seq.saturating_sub(1),
        }
    }

    pub fn stream_usage(&self, stream_id: u32) -> StreamUsage {
        self.streams.get(stream_id)
    }

    /// Seqs of a stream's messages, oldest first. Some may be dead already.
    pub fn stream_seqs(&self, stream_id: u32) -> Vec<u64> {
        self.streams.seqs(stream_id)
    }

    /// Mark a live record dead. `None` when there is none to mark.
    pub fn bury(&mut self, seq: u64) -> Option<Record> {
        let i = self.position(seq)?;
        let r = &mut self.records[i];
        if !r.is_live() {
            return None;
        }
        r.flags |= TOMBSTONE;
        let (r, bytes) = (*r, r.data_bytes());
        self.streams.removed(r.stream_id, bytes);
        if let Some(count) = self.segments.get_mut(r.segment) {
            count.live.sub(bytes);
        }
        if self.streams.is_stale(r.stream_id) {
            let mut seqs = self.stream_seqs(r.stream_id);
            seqs.retain(|&seq| self.get(seq).is_some_and(Record::is_live));
            self.streams.set_seqs(r.stream_id, seqs.into());
        }
        Some(r)
    }

    /// Bury the stream's oldest messages until the rest fits `keep`, at most
    /// `budget` of them. Returns how many died.
    pub fn trim_stream(&mut self, stream_id: u32, keep: &Keep, budget: u64) -> u64 {
        let mut died = 0;
        while died < budget {
            let Some(seq) = self.streams.oldest(stream_id) else {
                break;
            };
            match self.get(seq).copied() {
                Some(r) if r.is_live() => {
                    if keep.holds(self.streams.get(stream_id), r.seq, r.ts) {
                        break;
                    }
                    self.bury(seq);
                    died += 1;
                }
                _ => self.streams.forget_oldest(stream_id),
            }
        }
        died
    }

    /// Segments before `active` with nothing live in them.
    pub fn dead_segments(&self, active: u32) -> Vec<u32> {
        self.sealed(active)
            .filter(|(_, count)| count.live.messages == 0)
            .map(|(segment, _)| segment)
            .collect()
    }

    /// The first segment before `active` where most records are dead.
    pub fn sparse_segment(&self, active: u32) -> Option<u32> {
        self.sealed(active)
            .find(|(_, c)| c.live.messages > 0 && c.live.messages * 2 < c.records)
            .map(|(segment, _)| segment)
    }

    fn sealed(&self, active: u32) -> impl Iterator<Item = (u32, &SegmentCount)> {
        self.segments
            .iter()
            .take_while(move |(segment, _)| *segment < active)
    }

    /// Live bytes a segment still holds.
    pub fn live_bytes(&self, segment: u32) -> u64 {
        self.segments.get(segment).map_or(0, |c| c.live.bytes)
    }

    /// Forget a segment's dead records; `moved` gives each live one its new
    /// place. Returns how many were forgotten.
    pub fn drop_dead(&mut self, segment: u32, mut moved: impl FnMut(&mut Record)) -> u64 {
        let span = self.segment_span(segment);
        let mut kept = span.start;
        for i in span.clone() {
            let mut r = self.records[i];
            if r.is_live() {
                moved(&mut r);
                self.records[kept] = r;
                kept += 1;
            }
        }
        let dropped = (span.end - kept) as u64;
        self.records.drain(kept..span.end);
        if kept == span.start {
            self.segments.remove(segment);
        } else if let Some(count) = self.segments.get_mut(segment) {
            count.records -= dropped;
        }
        dropped
    }

    /// Forget every record. The sequence goes on from where it was.
    pub fn clear(&mut self) {
        self.records.clear();
        self.streams = StreamUsageTable::default();
        self.segments = Numbered::default();
    }
}
