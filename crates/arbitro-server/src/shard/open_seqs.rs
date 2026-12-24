//! The messages a place was given and nobody finished yet.
//!
//! They come in order and most of them finish in order, so this is a queue.
//! One that finishes in the middle stays as a dead entry until half are.

use std::collections::VecDeque;

/// Marks a dead entry. No seq gets this far.
const DONE: u64 = 1 << 63;

/// Below this many entries the dead ones are not worth a pass.
const COMPACT_MIN: usize = 64;

/// Ordered by seq. The first entry is never a dead one.
#[derive(Default)]
pub(in crate::shard) struct OpenSeqs {
    seqs: VecDeque<u64>,
    live: usize,
}

impl OpenSeqs {
    #[inline]
    pub(super) fn first(&self) -> Option<u64> {
        self.seqs.front().copied()
    }

    pub(super) fn iter(&self) -> impl Iterator<Item = u64> + '_ {
        self.seqs.iter().copied().filter(|s| s & DONE == 0)
    }

    #[inline]
    pub(super) fn insert(&mut self, seq: u64) {
        if self.seqs.back().is_none_or(|last| last & !DONE < seq) {
            self.seqs.push_back(seq);
            self.live += 1;
        } else {
            self.insert_among(seq);
        }
    }

    fn insert_among(&mut self, seq: u64) {
        match self.position(seq) {
            Ok(i) if self.seqs[i] == seq => return,
            Ok(i) => self.seqs[i] = seq,
            Err(i) => self.seqs.insert(i, seq),
        }
        self.live += 1;
    }

    #[inline]
    pub(super) fn remove(&mut self, seq: u64) {
        if self.seqs.front() != Some(&seq) {
            self.remove_among(seq);
            return;
        }
        self.live -= 1;
        self.seqs.pop_front();
        while self.seqs.front().is_some_and(|s| s & DONE != 0) {
            self.seqs.pop_front();
        }
    }

    pub(super) fn forget_before(&mut self, seq: u64) {
        while let Some(first) = self.first().filter(|&first| first < seq) {
            self.remove(first);
        }
    }

    fn remove_among(&mut self, seq: u64) {
        let Ok(i) = self.position(seq) else {
            return;
        };
        if self.seqs[i] != seq {
            return;
        }
        self.seqs[i] |= DONE;
        self.live -= 1;
        if self.seqs.len() >= COMPACT_MIN && self.live * 2 < self.seqs.len() {
            self.seqs.retain(|s| s & DONE == 0);
        }
    }

    fn position(&self, seq: u64) -> Result<usize, usize> {
        self.seqs.binary_search_by_key(&seq, |s| s & !DONE)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::*;

    /// The same as an ordered set, whatever the order.
    #[test]
    fn it_holds_what_a_set_would_hold() {
        let (mut open, mut model) = (OpenSeqs::default(), BTreeSet::new());
        let (mut rng, mut next) = (7u64, 1u64);
        for step in 0..200_000u32 {
            rng = rng.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
            let pick = rng >> 33;
            let near = next.saturating_sub(1 + pick % 300).max(1);
            match pick % 7 {
                0..=2 => {
                    next += 1 + pick % 3;
                    open.insert(next);
                    model.insert(next);
                }
                3 => {
                    open.insert(near);
                    model.insert(near);
                }
                4 | 5 => {
                    open.remove(near);
                    model.remove(&near);
                }
                _ => {
                    if let Some(first) = model.pop_first() {
                        open.remove(first);
                    }
                }
            }
            assert_eq!(open.first(), model.first().copied(), "step {step}");
            assert_eq!(open.live, model.len(), "step {step}");
        }
        let left: Vec<u64> = open.seqs.iter().copied().filter(|s| s & DONE == 0).collect();
        assert_eq!(left, model.into_iter().collect::<Vec<_>>());
    }

    /// One message nobody acks does not make it remember all that follow.
    #[test]
    fn what_is_done_behind_an_open_one_is_forgotten() {
        let mut open = OpenSeqs::default();
        open.insert(1);
        for seq in 2..100_000 {
            open.insert(seq);
            open.remove(seq);
        }
        assert_eq!(open.first(), Some(1));
        assert!(open.seqs.len() <= COMPACT_MIN, "{} kept", open.seqs.len());
    }
}
