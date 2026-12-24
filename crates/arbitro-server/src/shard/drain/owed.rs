//! What a place has passed and still has to give: messages that came back, and
//! those a subject limit held back.
//!
//! Offering all of it takes as many cycles as it takes: that is a round. When
//! one ends with nothing more to try, it rests until something changes.

use std::collections::BTreeMap;

/// Messages held back by a subject limit that one place steps over before it
/// stops instead. Bounds what a hot subject can make the drain remember.
pub(in crate::shard) const HELD_MAX: usize = 1024;

/// Why an owed message has not been given yet.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::shard) enum Wait {
    /// Nobody was asked yet, or whoever was had no room.
    Fresh,
    /// Everybody who could take it is at its limit for that subject.
    Limited { hash: u32 },
    /// No reader that came as far admits it. One that is behind may, or another
    /// subscription.
    Nobody,
}

pub(in crate::shard) struct Owed {
    seqs: BTreeMap<u64, Wait>,
    /// The round stands here. 0 = the next one has not begun.
    from: u64,
    /// Something changed since it began: another one has to follow.
    stale: bool,
    /// Somebody would have taken something and had no room.
    turned_away: bool,
}

impl Owed {
    pub(super) fn new() -> Self {
        Self {
            seqs: BTreeMap::new(),
            from: 0,
            stale: true,
            turned_away: false,
        }
    }

    #[inline]
    pub(super) fn is_empty(&self) -> bool {
        self.seqs.is_empty()
    }

    pub(super) fn contains(&self, seq: u64) -> bool {
        self.seqs.contains_key(&seq)
    }

    pub(super) fn add(&mut self, seq: u64) {
        self.seqs.insert(seq, Wait::Fresh);
        self.stale = true;
    }

    /// `false`: too many already.
    pub(super) fn hold(&mut self, seq: u64, wait: Wait) -> bool {
        let room = self.seqs.len() < HELD_MAX;
        if room {
            self.seqs.insert(seq, wait);
        }
        room
    }

    pub(super) fn settle(&mut self, seq: u64) {
        self.seqs.remove(&seq);
    }

    /// `seq` was offered. `turned_away`: somebody had no room for it.
    pub(super) fn keep(&mut self, seq: u64, wait: Wait, turned_away: bool) {
        self.seqs.insert(seq, wait);
        self.turned_away |= turned_away;
    }

    /// Credit came back: what a limit held may go now.
    pub(super) fn ask_again(&mut self) {
        self.stale = true;
    }

    /// Another place came past `seq`: whoever reads there may take it from now
    /// on. `false`: it is not owed here.
    pub(super) fn reach(&mut self, seq: u64) -> bool {
        let Some(wait) = self.seqs.get_mut(&seq) else {
            return false;
        };
        if *wait == Wait::Nobody {
            *wait = Wait::Fresh;
        }
        self.stale = true;
        true
    }

    /// There are other readers.
    pub(super) fn ask_everybody(&mut self) {
        self.stale = true;
        for wait in self.seqs.values_mut().filter(|w| **w == Wait::Nobody) {
            *wait = Wait::Fresh;
        }
    }

    #[inline]
    pub(super) fn is_due(&self) -> bool {
        !self.is_empty() && (self.from > 0 || self.stale || self.turned_away)
    }

    /// Up to `max` of the seqs that `may_go` lets through, from where the
    /// round stands. `true`: it does not end with these.
    pub(super) fn ask(
        &mut self,
        max: usize,
        may_go: impl Fn(Wait) -> bool,
        seqs: &mut Vec<u64>,
    ) -> bool {
        if self.from == 0 {
            self.stale = false;
            self.turned_away = false;
        }
        seqs.clear();
        let left = self.seqs.range(self.from..);
        seqs.extend(left.filter(|(_, w)| may_go(**w)).map(|(&s, _)| s).take(max));
        let more = seqs.len() == max;
        self.from = seqs.last().filter(|_| more).map_or(0, |last| last + 1);
        more || self.stale
    }

    /// Nobody has room left: the round goes on at `seq` another time.
    pub(super) fn pause_at(&mut self, seq: u64) {
        self.from = seq;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn asked(owed: &mut Owed, max: usize) -> (Vec<u64>, bool) {
        let mut seqs = Vec::new();
        let more = owed.ask(max, |w| w != Wait::Nobody, &mut seqs);
        (seqs, more)
    }

    #[test]
    fn a_round_gets_to_the_last_one_and_starts_over_if_something_changed() {
        let mut owed = Owed::new();
        (1..=5).for_each(|seq| owed.add(seq));
        assert_eq!(asked(&mut owed, 2), (vec![1, 2], true));
        owed.ask_again();
        assert_eq!(asked(&mut owed, 2), (vec![3, 4], true));
        assert_eq!(asked(&mut owed, 2), (vec![5], true), "credit came back meanwhile");
        assert_eq!(asked(&mut owed, 9), (vec![1, 2, 3, 4, 5], false));
        assert!(!owed.is_due());
    }

    #[test]
    fn it_stays_due_while_somebody_is_turned_away() {
        let mut owed = Owed::new();
        owed.add(1);
        asked(&mut owed, 9);
        owed.keep(1, Wait::Fresh, true);
        assert!(owed.is_due());
        asked(&mut owed, 9);
        owed.keep(1, Wait::Nobody, false);
        assert!(!owed.is_due());
        owed.ask_everybody();
        assert_eq!(asked(&mut owed, 9), (vec![1], false));
    }

    #[test]
    fn a_paused_round_goes_on_where_it_was() {
        let mut owed = Owed::new();
        (1..=4).for_each(|seq| owed.add(seq));
        asked(&mut owed, 9);
        owed.pause_at(3);
        assert!(owed.is_due());
        assert_eq!(asked(&mut owed, 9), (vec![3, 4], false));
    }

    #[test]
    fn a_hot_subject_can_only_hold_back_so_much() {
        let mut owed = Owed::new();
        let wait = Wait::Limited { hash: 7 };
        assert!((0..HELD_MAX as u64).all(|seq| owed.hold(seq, wait)));
        assert!(!owed.hold(HELD_MAX as u64, wait));
    }
}
