//! What the places of one addressee do for each other: what one was given the
//! others step over, and what one owes another may take.

use super::{Position, Positions};
use crate::shard::place::{admits, Addressee};

impl Positions {
    /// Did another place see to `seq`, so that this one steps over it? `pass`
    /// tells one look at a message from the next.
    ///
    /// In a group, whichever got there first did. A fanout subscription has a
    /// copy of its own coming, except of what was there before it joined, and
    /// of what its socket was sent for a sibling: the client hands that to both.
    #[inline]
    pub fn covered(&mut self, slot: u32, pass: u64, seq: u64, subject: &[u8]) -> bool {
        // All in step: none was here before.
        self.in_step < self.count && self.seen_by_kin(slot, pass, seq, subject)
    }

    fn seen_by_kin(&mut self, slot: u32, pass: u64, seq: u64, subject: &[u8]) -> bool {
        let p = self.at(slot);
        debug_assert!(!p.passed(seq, self.tail), "it would count as its own kin");
        let missed = seq < p.def.joined;
        let anyone = match p.def.addressee {
            Addressee::Queue(_) => true,
            Addressee::Consumer(_) => p.def.acks && missed,
        };
        if !anyone && (p.is_alone() || missed) {
            return false;
        }
        let (who, line) = (p.def.addressee, p.line);
        let (slots, tail, reached) = (&mut self.slots, self.tail, &mut self.reached_owed);
        // Nobody moves past it before the next pass: one answer does for all.
        let saw = |k: u32| {
            let Some(p) = slots[k as usize].as_mut() else {
                return false;
            };
            let saw = p.passed(seq, tail) && p.def.origin <= seq && admits(&p.def.filters, subject);
            *reached |= saw && p.owed.reach(seq);
            saw
        };
        let seen = self.families.seen(who, pass, subject, saw);
        match anyone {
            true => !seen.is_empty(),
            false => {
                // It may have stepped over it too, been read over another line
                // then, or be waiting for it: who takes what it leaves may not
                // be on this line.
                let sent = |p: &Position| {
                    p.line == line && p.def.joined.max(p.line_from) <= seq && !p.owed.contains(seq)
                };
                seen.iter().any(|&k| self.slots[k as usize].as_ref().is_some_and(sent))
            }
        }
    }

    /// Did a walk come past something owed at another place? Asked once.
    pub fn take_reached_owed(&mut self) -> bool {
        std::mem::take(&mut self.reached_owed)
    }

    /// Its addressee, if another place of it can take what this one is owed. A
    /// member of a group can always; for a consumer, only when nobody reads
    /// this one.
    pub fn shares_owed(&self, slot: u32) -> Option<Addressee> {
        let p = self.at(slot);
        let shares = matches!(p.def.addressee, Addressee::Queue(_)) || p.readers.is_empty();
        shares.then_some(p.def.addressee)
    }

    /// Of the bindings that may be given what this place is owed, one for each
    /// line.
    pub fn takers(&self, slot: u32) -> &[u32] {
        match self.shares_owed(slot) {
            Some(who) => self.families.lines(who),
            None => self.readers(slot),
        }
    }

    /// May who reads at `own` be given `seq`, which the place in `slot` owes?
    /// Not ahead of what `own` still has to read: whatever is behind the last
    /// one a place was given counts as seen to.
    pub fn may_take(&self, own: u32, slot: u32, seq: u64) -> bool {
        if own == slot {
            return true;
        }
        let own = self.at(own);
        // Of what came after it joined, a subscription had its own copy, or
        // the one its socket was sent for a sibling. Not what others left that
        // read elsewhere: they may come back for it.
        let left_to_it = || {
            let left = own.left.filter(|&(_, to)| seq < to);
            left.is_some_and(|(line, _)| self.at(slot).line == Some(line))
        };
        let had_none = || own.def.acks && (seq < own.def.joined || left_to_it());
        let shares = matches!(own.def.addressee, Addressee::Queue(_)) || had_none();
        shares && own.passed(seq, self.tail) && self.shares_owed(slot) == Some(own.def.addressee)
    }

    /// The place in `slot` goes without a copy of `seq` that is its own to ack:
    /// its line was sent the one of a sibling.
    pub fn leave_to_line(&mut self, slot: u32, seq: u64) {
        let p = self.at_mut(slot);
        p.left = p.line.map(|line| (line, seq + 1));
    }
}
