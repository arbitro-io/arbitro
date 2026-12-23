//! A place in the store: how far one addressee has got.
//!
//! A shard keeps the messages of all its streams in one sequence. Every
//! addressee reads it at its own pace, from its own place: what is behind the
//! place was given to it, what is ahead was not. Nobody waits for anybody.
//!
//! Two owners share the work and nothing else. The drain moves the places
//! (`drain/position.rs`). The command worker decides which ones exist and
//! remembers what was given and not finished (`ledger.rs`).

use std::sync::Arc;

use arbitro_engine_v2::common::{subject_covers, subject_matches, subjects_overlap};
use arbitro_engine_v2::types::{ConsumerId, QueueId};

/// Slots are reused. A birth never is: news about a place that is gone does
/// not touch the one that took its slot.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(in crate::shard) struct PlaceId {
    pub slot: u32,
    pub birth: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(in crate::shard) enum Addressee {
    /// A message goes to one member of the group. The group has one place per
    /// filter its members subscribe with.
    Queue(QueueId),
    /// Every subscription of the consumer gets its own copy, from its own place.
    Consumer(ConsumerId),
}

/// What a subscription asked for: sorted, without repeats. Empty = everything.
pub(in crate::shard) type Filters = Arc<[Vec<u8>]>;

pub(in crate::shard) fn filters(mut asked: Vec<Vec<u8>>) -> Filters {
    asked.sort();
    asked.dedup();
    asked.into()
}

pub(in crate::shard) fn admits(filters: &[Vec<u8>], subject: &[u8]) -> bool {
    filters.is_empty() || filters.iter().any(|f| subject_matches(f, subject))
}

/// Does `wide` admit everything `narrow` does?
pub(in crate::shard) fn covers(wide: &[Vec<u8>], narrow: &[Vec<u8>]) -> bool {
    let inside = |n: &Vec<u8>| wide.iter().any(|w| subject_covers(w, n));
    wide.is_empty() || (!narrow.is_empty() && narrow.iter().all(inside))
}

/// Is there a subject both admit?
pub(in crate::shard) fn overlap(a: &[Vec<u8>], b: &[Vec<u8>]) -> bool {
    let meets = |x: &Vec<u8>| b.iter().any(|y| subjects_overlap(x, y));
    a.is_empty() || b.is_empty() || a.iter().any(meets)
}

/// A place as the drain is told about it. Rides in the `DrainSnapshot`.
#[derive(Debug, Clone)]
pub(in crate::shard) struct PlaceDef {
    pub id: PlaceId,
    pub addressee: Addressee,
    pub filters: Filters,
    /// First seq the deliver policy of its readers allows.
    pub origin: u64,
    /// Where it begins. Between `origin` and here everything was finished
    /// before it was opened. Read once, when the drain first sees this birth.
    pub start: u64,
    /// The end of the store when it was opened. Of what is older, only what no
    /// other place of the consumer was given is still to be had.
    pub joined: u64,
    /// `false` = fire-and-forget: nothing is remembered of what was given.
    pub acks: bool,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn f(of: &[&str]) -> Filters {
        filters(of.iter().map(|s| s.as_bytes().to_vec()).collect())
    }

    #[test]
    fn filters_are_the_same_in_any_order() {
        assert_eq!(f(&["b", "a", "b"]), f(&["a", "b"]));
    }

    #[test]
    fn covering_is_admitting_everything_the_other_does() {
        assert!(covers(&f(&[]), &f(&["a.>"])));
        assert!(!covers(&f(&["a.>"]), &f(&[])), "nothing named is everything");
        assert!(covers(&f(&["a.>", "b"]), &f(&["a.x", "b"])));
        assert!(!covers(&f(&["a.>"]), &f(&["a.x", "b"])));
        assert!(admits(&f(&["a.*", "c"]), b"a.x") && !admits(&f(&["a.*", "c"]), b"b.x"));
        assert!(overlap(&f(&["a.*"]), &f(&["b", "*.x"])) && overlap(&f(&[]), &f(&["b"])));
        assert!(!overlap(&f(&["a.*"]), &f(&["b.*", "a"])));
    }
}
