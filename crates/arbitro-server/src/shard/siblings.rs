//! The places of one addressee, by slot. A subscription that looks for its own
//! does not have to look at every one of them.

use std::collections::BTreeSet;

use arbitro_engine_v2::common::SubjectTrie;
use smallvec::SmallVec;

use crate::shard::place::Filters;

/// So many are looked at sooner than the trie is walked.
const FEW: usize = 8;

#[derive(Default)]
pub(in crate::shard) struct Siblings {
    slots: BTreeSet<u32>,
    /// Each slot under every one of its filters.
    by_filter: SubjectTrie<u32>,
}

impl Siblings {
    pub(in crate::shard) fn slots(&self) -> &BTreeSet<u32> {
        &self.slots
    }

    pub(in crate::shard) fn add(&mut self, slot: u32, filters: &Filters) {
        self.slots.insert(slot);
        for filter in named(filters) {
            self.by_filter.insert(filter, slot);
        }
    }

    pub(in crate::shard) fn remove(&mut self, slot: u32, filters: &Filters) {
        self.slots.remove(&slot);
        for filter in named(filters) {
            self.by_filter.retain(filter, |&s| s != slot);
        }
    }

    /// Whoever admits all that `filters` does is among these. Not all of these
    /// do, and one may be here twice.
    pub(in crate::shard) fn near(&self, filters: &Filters) -> SmallVec<[u32; 8]> {
        let mut near = SmallVec::new();
        // What covers `a.*` matches it, read as if it were a subject.
        if let Some(first) = named(filters).next() {
            self.by_filter.find_matches(first, |&slot| near.push(slot));
        }
        near
    }

    /// Whoever admits `subject` is among those `found` is called with. Like in
    /// `near`, not all of them do, and one may come twice.
    #[inline]
    pub(in crate::shard) fn near_subject(&self, subject: &[u8], mut found: impl FnMut(u32)) {
        if self.slots.len() <= FEW {
            self.slots.iter().for_each(|&slot| found(slot));
        } else {
            self.by_filter.find_matches(subject, |&slot| found(slot));
        }
    }
}

/// None at all is everything.
fn named(filters: &Filters) -> impl Iterator<Item = &[u8]> {
    let everything = filters.is_empty().then_some(&b">"[..]);
    everything.into_iter().chain(filters.iter().map(Vec::as_slice))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::shard::place::{admits, covers, filters};

    fn places() -> Vec<Filters> {
        let asked: [&[&str]; 14] = [
            &[], &[">"], &["*"], &["a"], &["a.>"], &["a.*"], &["a.b"], &["a.b.>"], &["a.*.c"],
            &["*.b"], &["*.*.>"], &["a.b", "a.c"], &["a.b", "x.>"], &["a.b.c", "a.c", "x.y"],
        ];
        let owned = |of: &[&str]| filters(of.iter().map(|f| f.as_bytes().to_vec()).collect());
        asked.iter().map(|of| owned(of)).collect()
    }

    #[test]
    fn nobody_who_admits_it_all_is_missed() {
        let places = places();
        let mut siblings = Siblings::default();
        for (slot, of) in places.iter().enumerate() {
            siblings.add(slot as u32, of);
        }
        for narrow in &places {
            let near = siblings.near(narrow);
            let wide = (0..places.len()).filter(|&slot| covers(&places[slot], narrow));
            let missed: Vec<_> = wide.filter(|&slot| !near.contains(&(slot as u32))).collect();
            assert!(missed.is_empty(), "{missed:?} admit {narrow:?}");
        }
        // The same when they are few.
        for count in [places.len(), FEW] {
            (count..siblings.slots().len()).for_each(|slot| siblings.remove(slot as u32, &places[slot]));
            for subject in ["a", "b", "a.b", "a.c", "a.b.c", "x.y", "x.b.z"] {
                let mut near = Vec::new();
                siblings.near_subject(subject.as_bytes(), |slot| near.push(slot as usize));
                let missed = (0..count).filter(|s| !near.contains(s));
                let missed: Vec<_> = missed.filter(|&s| admits(&places[s], subject.as_bytes())).collect();
                assert!(missed.is_empty(), "{missed:?} admit {subject}");
            }
        }
    }

    #[test]
    fn only_those_around_a_filter_are_looked_at() {
        let mut siblings = Siblings::default();
        let user = |n: u32| filters(vec![format!("user.{n}").into_bytes()]);
        (0..1000).for_each(|n| siblings.add(n, &user(n)));
        siblings.add(1000, &filters(vec![]));
        let near = |s: &Siblings| {
            let mut near = s.near(&user(7)).to_vec();
            near.sort_unstable();
            near
        };
        assert_eq!(near(&siblings), [7, 1000]);
        let mut asked = Vec::new();
        siblings.near_subject(b"user.8", |slot| asked.push(slot));
        asked.sort_unstable();
        assert_eq!(asked, [8, 1000]);
        siblings.remove(7, &user(7));
        siblings.remove(1000, &filters(vec![]));
        assert_eq!((near(&siblings), siblings.slots().len()), (vec![], 999));
    }
}
