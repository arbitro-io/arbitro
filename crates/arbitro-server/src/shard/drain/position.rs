//! Where every place stands in the store, seen from the drain.
//!
//! Most places are in step: they share one position, the tail, and cost
//! nothing until a message matches them. One that has no room for a message
//! falls behind at that message and goes on alone. It waits, or it catches up,
//! and nobody else notices.

use std::collections::HashMap;

use arbitro_engine_v2::types::ConnectionId;

use super::owed::{Owed, Wait};
use crate::shard::place::{admits, Addressee, PlaceDef, PlaceId};

/// Which places a walk moves.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::shard) enum Walk {
    /// The ones in step.
    Tail,
    /// The ones that may move this cycle and stand here or further on.
    From(u64),
}

pub(in crate::shard) struct Position {
    pub def: PlaceDef,
    /// Bindings that read from it, as indices into the snapshot.
    readers: Vec<u32>,
    pub owed: Owed,
    /// First seq it has not passed. `None`: in step.
    next: Option<u64>,
    family: u32,
    /// Socket of its only reader, when another place of the same consumer is
    /// read over it too. What that socket was sent, both have seen.
    shared_socket: Option<ConnectionId>,
    /// It has room and something to read this cycle.
    moving: bool,
    listed: bool,
}

impl Position {
    fn new(def: PlaceDef) -> Self {
        let mut owed = Owed::new();
        def.owed.iter().for_each(|&seq| owed.add(seq));
        Self {
            next: Some(def.start),
            def,
            readers: Vec::new(),
            owed,
            family: 0,
            shared_socket: None,
            moving: false,
            listed: false,
        }
    }

    /// Does no other place of the consumer read over the same socket?
    #[inline]
    pub fn is_alone(&self) -> bool {
        self.shared_socket.is_none()
    }
}

#[derive(Default)]
pub(in crate::shard) struct Positions {
    slots: Vec<Option<Position>>,
    /// Places there are.
    count: usize,
    /// First seq the places in step have not passed.
    tail: u64,
    in_step: usize,
    /// Places not in step, or owed something, that somebody reads for.
    listed: Vec<u32>,
    /// Slots by addressee.
    families: Vec<Vec<u32>>,
}

impl Positions {
    // ── Which places there are ──────────────────────────────────────────

    /// Take over a new snapshot. `readers`: slot and socket of each binding.
    pub fn sync(&mut self, defs: &[PlaceDef], readers: &[(u32, ConnectionId)]) {
        let slots = defs.iter().map(|d| d.id.slot as usize + 1).max();
        let mut before = std::mem::take(&mut self.slots);
        before.resize_with(slots.unwrap_or(0).max(before.len()), || None);
        self.slots.resize_with(slots.unwrap_or(0), || None);
        for def in defs {
            let slot = def.id.slot as usize;
            let kept = before[slot].take().filter(|p| p.def.id == def.id);
            self.slots[slot] = Some(kept.unwrap_or_else(|| Position::new(def.clone())));
        }
        self.count = defs.len();
        self.seat(readers);
        self.group(defs);
        self.list();
    }

    fn seat(&mut self, readers: &[(u32, ConnectionId)]) {
        for p in self.slots.iter_mut().flatten() {
            p.readers.clear();
            p.shared_socket = None;
        }
        let mut sockets = HashMap::<_, u32, foldhash::fast::FixedState>::default();
        for (binding, &(slot, socket)) in readers.iter().enumerate() {
            let Some(Some(p)) = self.slots.get_mut(slot as usize) else {
                continue;
            };
            p.readers.push(binding as u32);
            if matches!(p.def.addressee, Addressee::Queue(_)) {
                continue;
            }
            let first = *sockets.entry((p.def.addressee, socket)).or_insert(slot);
            if first != slot {
                self.at_mut(first).shared_socket = Some(socket);
                self.at_mut(slot).shared_socket = Some(socket);
            }
        }
    }

    fn group(&mut self, defs: &[PlaceDef]) {
        let mut families = HashMap::<_, u32, foldhash::fast::FixedState>::default();
        self.families.clear();
        for def in defs {
            let family = *families.entry(def.addressee).or_insert_with(|| {
                self.families.push(Vec::new());
                self.families.len() as u32 - 1
            });
            self.families[family as usize].push(def.id.slot);
            self.at_mut(def.id.slot).family = family;
        }
    }

    /// A place that lost its last reader stays where it was. One that got a
    /// reader back starts from there.
    fn list(&mut self) {
        self.in_step = 0;
        self.listed.clear();
        for slot in 0..self.slots.len() as u32 {
            let Some(p) = &self.slots[slot as usize] else {
                continue;
            };
            let read = !p.readers.is_empty();
            let mut family = self.families[p.family as usize].iter();
            let heirs = !p.owed.is_empty() && family.any(|&k| !self.at(k).readers.is_empty());
            let tail = self.tail;
            let p = self.at_mut(slot);
            if !read {
                p.next.get_or_insert(tail);
            }
            p.owed.ask_everybody();
            p.listed = heirs || (read && p.next.is_some());
            let (listed, in_step) = (p.listed, p.next.is_none());
            self.in_step += in_step as usize;
            if listed {
                self.listed.push(slot);
            }
        }
    }

    // ── What the command worker says ────────────────────────────────────

    /// `seq` was given at `id` and has to be given again.
    pub fn owe(&mut self, id: PlaceId, seq: u64) {
        let Some(Some(p)) = self.slots.get_mut(id.slot as usize) else {
            return;
        };
        if p.def.id == id {
            p.owed.add(seq);
            self.enlist(id.slot);
        }
    }

    /// Credit came back.
    pub fn ask_again(&mut self) {
        for i in 0..self.listed.len() {
            self.at_mut(self.listed[i]).owed.ask_again();
        }
    }

    fn enlist(&mut self, slot: u32) {
        if !std::mem::replace(&mut self.at_mut(slot).listed, true) {
            self.listed.push(slot);
        }
    }

    // ── A cycle ─────────────────────────────────────────────────────────

    /// Is there a place that could move, if the bindings `reads` says could?
    pub fn can_move(&self, reads: impl Fn(u32) -> bool) -> bool {
        let open = |&slot: &u32| {
            let mut family = self.families[self.at(slot).family as usize].iter();
            family.any(|&k| self.at(k).readers.iter().any(|&b| reads(b)))
        };
        self.in_step > 0 || self.listed.iter().any(open)
    }

    /// Find what can move while the store ends at `end`: the places with
    /// something to be given again go to `owing`, those that can walk to
    /// `walking`, nearest first.
    pub fn plan(
        &mut self,
        end: u64,
        mut has_room: impl FnMut(u32) -> bool,
        owing: &mut Vec<u32>,
        walking: &mut Vec<(u64, u32)>,
    ) {
        let mut listed = std::mem::take(&mut self.listed);
        listed.retain(|&slot| {
            let p = self.at(slot);
            if p.owed.is_due() && self.takers(slot).any(&mut has_room) {
                owing.push(slot);
            }
            let next = p.next.filter(|&next| next < end);
            let next = next.filter(|_| p.readers.iter().any(|&b| has_room(b)));
            let p = self.at_mut(slot);
            p.listed = p.next.is_some() || !p.owed.is_empty();
            p.moving = next.is_some();
            walking.extend(next.map(|next| (next, slot)));
            p.listed
        });
        self.listed = listed;
        walking.sort_unstable();
        self.fall_in(walking);
    }

    /// Those that stand at the tail are in step again. With nobody in step the
    /// tail is wherever the furthest one stands.
    fn fall_in(&mut self, walking: &mut Vec<(u64, u32)>) {
        if self.in_step == 0 {
            if let Some(&(furthest, _)) = walking.last() {
                self.tail = furthest;
            }
        }
        let tail = self.tail;
        walking.retain(|&(next, slot)| {
            if next == tail {
                self.at_mut(slot).next = None;
                self.in_step += 1;
            }
            next != tail
        });
    }

    #[inline]
    pub fn tail(&self) -> u64 {
        self.tail
    }

    #[inline]
    pub fn in_step(&self) -> usize {
        self.in_step
    }

    #[inline]
    pub fn listed(&self) -> usize {
        self.listed.len()
    }

    /// Where this place goes on, if it moves this cycle.
    #[inline]
    pub fn moving(&self, slot: u32) -> Option<u64> {
        let p = self.at(slot);
        p.next.filter(|_| p.moving)
    }

    /// Does `walk` bring `seq` to this place?
    #[inline]
    pub fn reads(&self, slot: u32, seq: u64, walk: Walk) -> bool {
        let Some(Some(p)) = self.slots.get(slot as usize) else {
            return false;
        };
        match (walk, p.next) {
            (Walk::Tail, next) => next.is_none(),
            (Walk::From(from), Some(next)) => p.moving && from <= next && next <= seq,
            (Walk::From(_), None) => false,
        }
    }

    /// No room for `seq`: this place stays here.
    pub fn stop(&mut self, slot: u32, seq: u64) {
        let p = self.at_mut(slot);
        p.moving = false;
        if p.next.replace(seq).is_none() {
            self.in_step -= 1;
        }
        self.enlist(slot);
    }

    /// Everything before `to` was read. `walking` as `plan` left it.
    pub fn advance(&mut self, walk: Walk, to: u64, walking: &[(u64, u32)]) {
        let from = match walk {
            Walk::Tail => {
                self.tail = to;
                return;
            }
            Walk::From(from) => from,
        };
        let falls_in = to == self.tail && self.in_step > 0;
        for &(_, slot) in walking {
            let p = self.at_mut(slot);
            if p.moving && p.next.is_some_and(|next| from <= next && next <= to) {
                p.next = (!falls_in).then_some(to);
                self.in_step += falls_in as usize;
            }
        }
    }

    // ── One message ─────────────────────────────────────────────────────

    #[inline]
    pub fn at(&self, slot: u32) -> &Position {
        self.slots[slot as usize].as_ref().expect("a slot of this snapshot")
    }

    #[inline]
    pub fn at_mut(&mut self, slot: u32) -> &mut Position {
        self.slots[slot as usize].as_mut().expect("a slot of this snapshot")
    }

    fn kin(&self, slot: u32) -> impl Iterator<Item = u32> + '_ {
        let family = &self.families[self.at(slot).family as usize];
        family.iter().copied().filter(move |&k| k != slot)
    }

    #[inline]
    fn passed(&self, slot: u32, seq: u64) -> bool {
        self.at(slot).next.unwrap_or(self.tail) > seq
    }

    /// Did another place see to `seq`, so that this one steps over it?
    ///
    /// In a group, whichever got there first did. A fanout subscription has a
    /// copy of its own coming, except of what was there before it joined, and
    /// of what its socket was sent for a sibling: the client hands that to both.
    #[inline]
    pub fn covered(&self, slot: u32, seq: u64, subject: &[u8]) -> bool {
        // All in step: none was here before.
        self.in_step < self.count && self.seen_by_kin(slot, seq, subject)
    }

    fn seen_by_kin(&self, slot: u32, seq: u64, subject: &[u8]) -> bool {
        let p = self.at(slot);
        let missed = seq < p.def.joined;
        let anyone = match p.def.addressee {
            Addressee::Queue(_) => true,
            Addressee::Consumer(_) => p.def.acks && missed,
        };
        if !anyone && (p.is_alone() || missed) {
            return false;
        }
        self.kin(slot).any(|k| {
            let kin = self.at(k);
            self.passed(k, seq)
                && kin.def.origin <= seq
                && (anyone || kin.shared_socket == p.shared_socket)
                && admits(&kin.def.filters, subject)
        })
    }

    /// Can another place of the addressee take what this one is owed? A member
    /// of a group can always; for a consumer, only when nobody reads this one.
    pub fn shares_owed(&self, slot: u32) -> bool {
        let p = self.at(slot);
        matches!(p.def.addressee, Addressee::Queue(_)) || p.readers.is_empty()
    }

    /// The bindings that may be given what this place is owed.
    pub fn takers(&self, slot: u32) -> impl Iterator<Item = u32> + '_ {
        let shared = self.shares_owed(slot);
        let kin = self.kin(slot).filter(move |_| shared);
        let places = std::iter::once(slot).chain(kin);
        places.flat_map(|k| self.at(k).readers.iter().copied())
    }

    /// Step over `seq` and give it later. `false`: too many already.
    pub fn hold(&mut self, slot: u32, seq: u64, wait: Wait) -> bool {
        let held = self.at_mut(slot).owed.hold(seq, wait);
        if held {
            self.enlist(slot);
        }
        held
    }
}

#[cfg(test)]
#[path = "position_tests.rs"]
mod tests;
