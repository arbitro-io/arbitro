//! What the subjects of each stream resolve to, remembered.

use std::collections::HashMap;

use arbitro_engine_v2::catalog::match_table::{MatchEntry, MatchTable, SubjectLimits};
use arbitro_engine_v2::types::ConsumerId;

/// Subjects remembered per stream. Past it all are forgotten and looked up
/// again: a stream may have a new subject for every message.
const SUBJECTS_MAX: usize = 16 * 1024;

/// A subject of one incarnation of a stream.
#[derive(Clone, Copy)]
pub(super) struct Subject<'a> {
    pub stream: u32,
    pub birth_seq: u64,
    pub hash: u32,
    pub bytes: &'a [u8],
}

pub(super) struct Resolved {
    /// SEC-5: two subjects can have one hash.
    subject: Box<[u8]>,
    /// The subscriptions whose patterns match. Literals come straight from
    /// the match table.
    pub patterns: Vec<MatchEntry>,
    /// How many messages of it a consumer may have in flight, for those that
    /// have a limit.
    pub limits: SubjectLimits,
}

impl Resolved {
    fn new(subject: Subject<'_>, mt: &MatchTable) -> Self {
        let mut patterns = Vec::new();
        mt.resolve_patterns(subject.bytes, &mut patterns);
        Self {
            subject: subject.bytes.into(),
            patterns,
            limits: mt.resolve_subject_limits(subject.bytes),
        }
    }
}

/// The limit of `consumer` among those of a subject.
#[inline]
pub(super) fn limit_of(limits: &[(ConsumerId, u32)], consumer: ConsumerId) -> Option<u32> {
    let at = limits.binary_search_by_key(&consumer, |(id, _)| *id).ok()?;
    Some(limits[at].1)
}

#[derive(Default)]
struct StreamSubjects {
    /// Of the incarnation these entries describe. The birth seq rides in the
    /// snapshot the drain reads, so a recycled stream id cannot be missed.
    birth_seq: u64,
    by_hash: HashMap<u32, Resolved, foldhash::fast::RandomState>,
}

/// Pure functions of the snapshot's match tables.
#[derive(Default)]
pub(in crate::shard) struct StreamCaches {
    by_stream: HashMap<u32, StreamSubjects, foldhash::fast::FixedState>,
}

impl StreamCaches {
    pub(super) fn resolve(&mut self, subject: Subject<'_>, mt: &MatchTable) -> &Resolved {
        let known = self.by_stream.entry(subject.stream).or_default();
        if known.birth_seq != subject.birth_seq || known.by_hash.len() >= SUBJECTS_MAX {
            known.by_hash.clear();
            known.birth_seq = subject.birth_seq;
        }
        let resolved = known
            .by_hash
            .entry(subject.hash)
            .or_insert_with(|| Resolved::new(subject, mt));
        if *resolved.subject != *subject.bytes {
            *resolved = Resolved::new(subject, mt);
        }
        resolved
    }

    /// The snapshot the entries were derived from is gone.
    pub(super) fn clear(&mut self) {
        self.by_stream.clear();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arbitro_engine_v2::types::{QueueId, SubscriptionId};

    fn table(pattern: &[u8]) -> MatchTable {
        let mut mt = MatchTable::new();
        let entry = MatchEntry {
            consumer_id: ConsumerId(1),
            queue_id: QueueId(0),
            subscription_id: SubscriptionId(1),
            binding_idx: 0,
        };
        mt.add_subscription(&[pattern.to_vec()], entry);
        mt
    }

    fn subject(bytes: &[u8], birth_seq: u64) -> Subject<'_> {
        Subject {
            stream: 1,
            birth_seq,
            hash: 7,
            bytes,
        }
    }

    #[test]
    fn subjects_with_one_hash_are_told_apart() {
        let (mt, mut caches) = (table(b"a.>"), StreamCaches::default());
        assert_eq!(caches.resolve(subject(b"a.x", 1), &mt).patterns.len(), 1);
        assert_eq!(caches.resolve(subject(b"b.x", 1), &mt).patterns.len(), 0);
        assert_eq!(caches.resolve(subject(b"a.x", 1), &mt).patterns.len(), 1);
    }

    #[test]
    fn a_recycled_stream_id_starts_from_nothing() {
        let mut caches = StreamCaches::default();
        assert_eq!(caches.resolve(subject(b"a.x", 1), &table(b"a.>")).patterns.len(), 1);
        assert_eq!(caches.resolve(subject(b"a.x", 9), &table(b"b.>")).patterns.len(), 0);
    }

    #[test]
    fn a_subject_per_message_does_not_grow_for_ever() {
        let (mt, mut caches) = (table(b"a.>"), StreamCaches::default());
        for n in 0..SUBJECTS_MAX as u32 * 2 {
            let bytes = format!("a.{n}");
            let mut subject = subject(bytes.as_bytes(), 1);
            subject.hash = n;
            caches.resolve(subject, &mt);
        }
        assert!(caches.by_stream[&1].by_hash.len() <= SUBJECTS_MAX);
    }
}
