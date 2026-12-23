//! Who reads the subjects of a stream, worked out when somebody subscribes.
//!
//! Level 5 — depends on `types` and `common`.
//!
//! Adding or removing a subscription visits its own filters and nothing else:
//! a connection may take thousands of them along when it goes.
//!
//! Its size is that of the filters and limits put in, never of what is
//! published. What a subject resolves to is remembered by the caller, if at all.

use std::collections::HashMap;

use foldhash::fast::FixedState;
use smallvec::SmallVec;

use crate::common::SubjectTrie;
use crate::types::*;

/// [`MatchEntry::binding_idx`] of a subscription without a binding. The drain
/// must skip it.
pub const BINDING_IDX_UNBOUND: u32 = u32::MAX;

/// A subscription that reads a subject.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MatchEntry {
    pub consumer_id: ConsumerId,
    pub queue_id: QueueId,
    pub subscription_id: SubscriptionId,
    /// Index of its binding in the snapshot of the server, which stamps it on
    /// its own copy of the table. [`BINDING_IDX_UNBOUND`] in the engine.
    pub binding_idx: u32,
}

/// Inline for a few: there is one for every subject the drain remembers.
pub type SubjectLimits = SmallVec<[(ConsumerId, u32); 2]>;

/// Ordered so that what counts for a consumer comes first: its limit for the
/// very subject, else the lowest of its patterns.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct Limit {
    consumer_id: ConsumerId,
    by_pattern: bool,
    max_inflight: u32,
}

#[derive(Clone, Default)]
pub struct MatchTable {
    /// SEC-5: by the subject itself. Two of them can have one 32-bit hash.
    exact: HashMap<Box<[u8]>, Vec<MatchEntry>, FixedState>,
    /// Subscriptions without a filter.
    catch_all: Vec<MatchEntry>,
    patterns: SubjectTrie<MatchEntry>,
    limits: SubjectTrie<Limit>,
}

impl MatchTable {
    pub fn new() -> Self {
        Self::default()
    }

    // ── Subscriptions ───────────────────────────────────────────────────

    /// Add a subscription. No `filters`: it reads every subject.
    pub fn add_subscription(&mut self, filters: &[Vec<u8>], entry: MatchEntry) {
        if filters.is_empty() {
            self.catch_all.push(entry);
        }
        for filter in filters {
            if is_pattern(filter) {
                self.patterns.insert(filter, entry);
                continue;
            }
            let readers = self.exact.entry(filter.as_slice().into()).or_default();
            // It may name one filter twice.
            if readers.last() != Some(&entry) {
                readers.push(entry);
            }
        }
    }

    /// Remove a subscription that was added with these `filters`.
    pub fn remove_subscription(&mut self, filters: &[Vec<u8>], id: SubscriptionId) {
        let others = |e: &MatchEntry| e.subscription_id != id;
        if filters.is_empty() {
            self.catch_all.retain(others);
        }
        for filter in filters {
            if is_pattern(filter) {
                self.patterns.retain(filter, others);
            } else if let Some(readers) = self.exact.get_mut(filter.as_slice()) {
                readers.retain(others);
                if readers.is_empty() {
                    self.exact.remove(filter.as_slice());
                }
            }
        }
    }

    /// Set the `binding_idx` of every entry. For the copy of the server.
    pub fn stamp_bindings(&mut self, binding_idx: impl Fn(SubscriptionId) -> u32) {
        let exact = self.exact.values_mut().flatten();
        for e in exact.chain(&mut self.catch_all).chain(self.patterns.values_mut()) {
            e.binding_idx = binding_idx(e.subscription_id);
        }
    }

    /// Who reads `subject`, but for those who do by a pattern.
    #[inline]
    pub fn lookup(&self, subject: &[u8]) -> MatchResult<'_> {
        MatchResult {
            exact: self.exact.get(subject).map_or(&[], Vec::as_slice),
            catch_all: &self.catch_all,
        }
    }

    #[inline]
    pub fn has_patterns(&self) -> bool {
        !self.patterns.is_empty()
    }

    /// Put in `out` who reads `subject` by a pattern, each of them once.
    pub fn resolve_patterns(&self, subject: &[u8], out: &mut Vec<MatchEntry>) {
        self.patterns.find_matches(subject, |e| out.push(*e));
        // Two patterns of one subscription may match.
        out.sort_unstable_by_key(|e| e.subscription_id);
        out.dedup_by_key(|e| e.subscription_id);
    }

    // ── Subject limits ──────────────────────────────────────────────────

    /// `consumer_id` may have so many messages of each subject in flight.
    pub fn add_subject_limit(&mut self, consumer_id: ConsumerId, pattern: &[u8], max_inflight: u32) {
        let by_pattern = is_pattern(pattern);
        self.limits.insert(pattern, Limit { consumer_id, by_pattern, max_inflight });
    }

    pub fn remove_subject_limit(&mut self, consumer_id: ConsumerId, pattern: &[u8]) {
        self.limits.retain(pattern, |l| l.consumer_id != consumer_id);
    }

    #[inline]
    pub fn has_subject_limits(&self) -> bool {
        !self.limits.is_empty()
    }

    /// The consumers with a limit for `subject`, in order, and which.
    pub fn resolve_subject_limits(&self, subject: &[u8]) -> SubjectLimits {
        let mut found = SmallVec::<[Limit; 4]>::new();
        self.limits.find_matches(subject, |l| found.push(*l));
        found.sort_unstable();
        found.dedup_by_key(|l| l.consumer_id);
        found.iter().map(|l| (l.consumer_id, l.max_inflight)).collect()
    }
}

fn is_pattern(filter: &[u8]) -> bool {
    filter.contains(&b'*') || filter.contains(&b'>')
}

/// Result of a match table lookup. Combines exact + catch-all.
pub struct MatchResult<'a> {
    pub exact: &'a [MatchEntry],
    pub catch_all: &'a [MatchEntry],
}

impl MatchResult<'_> {
    /// Total number of matched consumers.
    #[inline]
    pub fn count(&self) -> usize {
        self.exact.len() + self.catch_all.len()
    }

    /// Whether any consumer matched.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.exact.is_empty() && self.catch_all.is_empty()
    }

    /// Iterate over all matched entries (exact first, then catch-all).
    #[inline]
    pub fn iter(&self) -> impl Iterator<Item = &MatchEntry> {
        self.exact.iter().chain(self.catch_all.iter())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::{subject_matches, wire_hash_32};

    /// A table with these subscriptions: `(id, filters)`.
    fn table(subscriptions: &[(u32, &[&str])]) -> MatchTable {
        let mut mt = MatchTable::new();
        for &(id, filters) in subscriptions {
            mt.add_subscription(&owned(filters), entry(id));
        }
        mt
    }

    fn owned(filters: &[&str]) -> Vec<Vec<u8>> {
        filters.iter().map(|f| f.as_bytes().to_vec()).collect()
    }

    fn entry(id: u32) -> MatchEntry {
        MatchEntry {
            consumer_id: ConsumerId(id),
            queue_id: QueueId(0),
            subscription_id: SubscriptionId(id),
            binding_idx: BINDING_IDX_UNBOUND,
        }
    }

    fn ids(found: &[MatchEntry]) -> Vec<u32> {
        found.iter().map(|e| e.subscription_id.0).collect()
    }

    fn by_pattern(mt: &MatchTable, subject: &[u8]) -> Vec<u32> {
        let mut out = Vec::new();
        mt.resolve_patterns(subject, &mut out);
        ids(&out)
    }

    #[test]
    fn a_literal_and_no_filter_at_all() {
        let mt = table(&[(1, &["beef"]), (2, &["dead"]), (3, &[])]);
        let found = mt.lookup(b"beef");
        assert_eq!((ids(found.exact), ids(found.catch_all)), (vec![1], vec![3]));
        let found = mt.lookup(b"else");
        assert_eq!((ids(found.exact), ids(found.catch_all)), (vec![], vec![3]));
    }

    /// The first who subscribed used to be the only one who got anything.
    #[test]
    fn two_subjects_with_one_hash_keep_their_readers() {
        let (a, b) = ("user.84610", "user.199137");
        assert_eq!(wire_hash_32(a.as_bytes()), wire_hash_32(b.as_bytes()));
        let mut mt = table(&[(1, &[a]), (2, &[b])]);
        assert_eq!(ids(mt.lookup(a.as_bytes()).exact), [1]);
        assert_eq!(ids(mt.lookup(b.as_bytes()).exact), [2]);
        mt.remove_subscription(&owned(&[a]), SubscriptionId(1));
        assert_eq!(ids(mt.lookup(b.as_bytes()).exact), [2]);
    }

    #[test]
    fn who_matches_by_two_patterns_is_there_once() {
        let mt = table(&[(2, &["orders.*", "orders.>"]), (1, &[">"])]);
        assert_eq!(by_pattern(&mt, b"orders.new"), [1, 2]);
        assert_eq!(by_pattern(&mt, b"users.new"), [1]);
        assert!(mt.lookup(b"orders.new").is_empty());
    }

    #[test]
    fn one_filter_named_twice_counts_once() {
        let mt = table(&[(1, &["beef", "beef"])]);
        assert_eq!(ids(mt.lookup(b"beef").exact), [1]);
    }

    #[test]
    fn a_subscription_is_removed_from_everywhere_and_the_others_stay() {
        let mixed: &[&str] = &["beef", "beef", "a.*", "a.>"];
        let mut mt = table(&[(1, mixed), (2, mixed), (3, &[])]);
        mt.remove_subscription(&owned(mixed), SubscriptionId(1));
        mt.remove_subscription(&[], SubscriptionId(3));
        assert_eq!(ids(mt.lookup(b"beef").exact), [2]);
        assert!(mt.lookup(b"beef").catch_all.is_empty());
        assert_eq!(by_pattern(&mt, b"a.b"), [2]);
        mt.remove_subscription(&owned(mixed), SubscriptionId(2));
        assert!(mt.exact.is_empty() && !mt.has_patterns());
    }

    /// Two subscriptions of one consumer on one connection are two bindings.
    #[test]
    fn every_entry_gets_the_index_of_its_own_binding() {
        let mut mt = table(&[(1, &["beef", "a.*"]), (2, &["beef"]), (3, &[])]);
        mt.stamp_bindings(|id| if id.0 == 2 { BINDING_IDX_UNBOUND } else { id.0 * 10 });
        let places = |found: &[MatchEntry]| found.iter().map(|e| e.binding_idx).collect::<Vec<_>>();
        assert_eq!(places(mt.lookup(b"beef").exact), [10, BINDING_IDX_UNBOUND]);
        assert_eq!(places(mt.lookup(b"beef").catch_all), [30]);
        let mut out = Vec::new();
        mt.resolve_patterns(b"a.b", &mut out);
        assert_eq!(places(&out), [10]);
    }

    #[test]
    fn a_limit_is_of_its_consumer_alone_and_goes_with_it() {
        let mut mt = MatchTable::new();
        let (one, two) = (ConsumerId(1), ConsumerId(2));
        mt.add_subject_limit(two, b"a.>", 5);
        mt.add_subject_limit(one, b"a.>", 9);
        mt.add_subject_limit(one, b"a.*", 3);
        mt.add_subject_limit(one, b"a.hot", 7);
        assert_eq!(mt.resolve_subject_limits(b"a.b")[..], [(one, 3), (two, 5)]);
        // The one for the very subject goes before those of the patterns.
        assert_eq!(mt.resolve_subject_limits(b"a.hot")[..], [(one, 7), (two, 5)]);
        assert!(mt.resolve_subject_limits(b"b").is_empty());
        for pattern in [&b"a.>"[..], b"a.*", b"a.hot"] {
            mt.remove_subject_limit(one, pattern);
        }
        assert_eq!(mt.resolve_subject_limits(b"a.hot")[..], [(two, 5)]);
        mt.remove_subject_limit(two, b"a.>");
        assert!(!mt.has_subject_limits());
    }

    // ── subject_matches tests ────────────────────────────────────────────

    #[test]
    fn literal_match() {
        assert!(subject_matches(b"orders.created", b"orders.created"));
        assert!(!subject_matches(b"orders.created", b"orders.updated"));
    }

    #[test]
    fn star_wildcard() {
        assert!(subject_matches(b"orders.*", b"orders.created"));
        assert!(subject_matches(b"orders.*", b"orders.updated"));
        assert!(!subject_matches(b"orders.*", b"orders.us.created"));
        assert!(!subject_matches(b"orders.*", b"users.created"));
    }

    #[test]
    fn gt_wildcard() {
        assert!(subject_matches(b"orders.>", b"orders.created"));
        assert!(subject_matches(b"orders.>", b"orders.us.created"));
        assert!(!subject_matches(b"orders.>", b"users.created"));
    }

    #[test]
    fn bare_gt_matches_all() {
        assert!(subject_matches(b">", b"anything"));
        assert!(subject_matches(b">", b"a.b.c"));
    }

    #[test]
    fn mixed_wildcards() {
        assert!(subject_matches(b"*.orders.>", b"us.orders.created"));
        assert!(subject_matches(b"*.orders.>", b"eu.orders.updated.v2"));
        assert!(!subject_matches(b"*.orders.>", b"us.users.created"));
    }
}
