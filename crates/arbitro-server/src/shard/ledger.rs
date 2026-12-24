//! The command worker's side of the places (see `place.rs`): which ones exist,
//! which binding reads from which, and what was given and is not finished.
//!
//! A place outlives its reader. What a subscription leaves behind waits for the
//! next one with the same filter, so a reconnect goes on where it stopped.

use std::collections::{HashMap, HashSet};

use arbitro_common::{Progress, Slice};
use arbitro_engine_v2::types::{BindingId, ConsumerId, QueueId};

use crate::shard::open_seqs::OpenSeqs;
use crate::shard::place::{covers, Addressee, Filters, PlaceDef, PlaceId};
use crate::shard::siblings::Siblings;

/// Places without a reader one addressee may keep of those that owe nothing.
/// Past it the one that got least far is forgotten: that filter would start
/// over, nothing is lost.
const VACANT_CAP: usize = 64;

/// Unfinished messages of one place that are put down one by one. What it was
/// given from the next one on comes again after a restart, acked or not.
const OPEN_CAP: usize = 1024;

/// A subscription looking for its place.
pub(in crate::shard) struct Reader {
    pub addressee: Addressee,
    pub filters: Filters,
    pub acks: bool,
    /// First seq its deliver policy allows.
    pub origin: u64,
    /// One past the last message in the store.
    pub end: u64,
}

struct Place {
    def: PlaceDef,
    readers: u32,
    /// Highest seq given, or `start - 1`.
    top: u64,
    /// Highest seq finished, or `start - 1`.
    finished: u64,
    /// Given and not finished: in flight, waiting to be given again, or held
    /// back by a subject limit.
    open: OpenSeqs,
    /// Nothing from `start` on was given here since the broker started. What
    /// was in flight before that comes again.
    recalled: bool,
    /// Sweeps seen without a reader. News about it may still be on its way
    /// during the first.
    idle: u8,
}

impl Place {
    /// Everything this place was given up to here is finished.
    fn floor(&self) -> u64 {
        self.open.first().map_or(self.top, |first| first - 1)
    }

    fn is_twin_of(&self, filters: &Filters, origin: u64) -> bool {
        self.def.filters == *filters && self.def.origin == origin
    }
}

#[derive(Default)]
pub(in crate::shard) struct Ledger {
    slots: Vec<Option<Place>>,
    free: Vec<u32>,
    births: u32,
    by_addressee: HashMap<Addressee, Siblings, foldhash::fast::FixedState>,
    by_binding: HashMap<BindingId, PlaceId, foldhash::fast::FixedState>,
    /// Who got further since `take_moved`.
    moved: HashSet<Addressee, foldhash::fast::FixedState>,
}

impl Ledger {
    // ── Readers ─────────────────────────────────────────────────────────

    /// Is there anything to go by, or does the first reader need `recall`?
    pub(in crate::shard) fn knows(&self, addressee: Addressee) -> bool {
        self.by_addressee.contains_key(&addressee)
    }

    /// Open the places an addressee had before the broker started. Vacant:
    /// each waits for the reader that asks for its filters.
    pub(in crate::shard) fn recall(&mut self, addressee: Addressee, known: Progress) {
        for (slice, done) in known {
            let slot = self.open_place(PlaceDef {
                id: PlaceId { slot: 0, birth: 0 },
                addressee,
                filters: slice.filters,
                origin: slice.origin,
                start: slice.origin.max(done.top + 1),
                owed: done.open.as_slice().into(),
                joined: 0,
                acks: true,
            });
            let place = self.slots[slot as usize].as_mut().expect("just opened");
            place.recalled = true;
            done.open.into_iter().for_each(|seq| place.open.insert(seq));
        }
    }

    pub(in crate::shard) fn join(&mut self, binding: BindingId, who: Reader) -> PlaceId {
        let slot = match self.vacancy(&who) {
            Some(slot) => slot,
            None => {
                let start = who.origin.max(self.finished_for(&who) + 1);
                self.open_place(PlaceDef {
                    id: PlaceId { slot: 0, birth: 0 },
                    addressee: who.addressee,
                    filters: who.filters,
                    origin: who.origin,
                    start,
                    owed: [].into(),
                    joined: who.end,
                    acks: who.acks,
                })
            }
        };
        let place = self.slots[slot as usize].as_mut().expect("just found");
        place.readers += 1;
        place.idle = 0;
        self.by_binding.insert(binding, place.def.id);
        place.def.id
    }

    pub(in crate::shard) fn leave(&mut self, binding: BindingId) {
        let Some(id) = self.by_binding.remove(&binding) else {
            return;
        };
        let Some(place) = self.at(id) else {
            return;
        };
        place.readers -= 1;
        if !place.def.acks && matches!(place.def.addressee, Addressee::Consumer(_)) {
            self.close(id.slot);
        }
    }

    #[inline]
    pub(in crate::shard) fn place_of(&self, binding: BindingId) -> Option<PlaceId> {
        self.by_binding.get(&binding).copied()
    }

    /// A group shares its place. A fanout subscription takes over the one it
    /// left, unless another instance went on with the same filter meanwhile.
    fn vacancy(&self, who: &Reader) -> Option<u32> {
        let twins = || {
            self.near(who.addressee, &who.filters)
                .filter(|p| p.is_twin_of(&who.filters, who.origin))
        };
        let fanout = matches!(who.addressee, Addressee::Consumer(_));
        if fanout && (!who.acks || twins().any(|p| p.readers > 0)) {
            return None;
        }
        twins().max_by_key(|p| p.top).map(|p| p.def.id.slot)
    }

    /// Up to where everything `who` could ask for is finished.
    fn finished_for(&self, who: &Reader) -> u64 {
        self.near(who.addressee, &who.filters)
            .filter(|p| who.acks && p.def.origin <= who.origin)
            .filter(|p| covers(&p.def.filters, &who.filters))
            .map(Place::floor)
            .max()
            .unwrap_or(0)
    }

    // ── Messages ────────────────────────────────────────────────────────

    /// The drain passed `seqs` at `place`: given, or held back for later.
    /// `false`: that place is gone.
    pub(in crate::shard) fn given(
        &mut self,
        place: PlaceId,
        seqs: impl Iterator<Item = u64>,
    ) -> bool {
        let Some(place) = self.at(place) else {
            return false;
        };
        for seq in seqs {
            place.recalled &= seq < place.def.start;
            place.open.insert(seq);
            place.top = place.top.max(seq);
        }
        true
    }

    /// `seq` was given at another place, or is no longer in the store.
    pub(in crate::shard) fn let_go(&mut self, place: PlaceId, seq: u64) {
        if let Some(place) = self.at(place) {
            place.def.let_go(seq);
        }
        self.finish(place, seq);
    }

    /// `seq` needs no more giving here.
    pub(in crate::shard) fn finish(&mut self, place: PlaceId, seq: u64) {
        let Some(place) = self.at(place) else {
            return;
        };
        place.open.remove(seq);
        place.finished = place.finished.max(seq);
        let addressee = place.def.addressee;
        self.moved.insert(addressee);
    }

    // ── Progress ────────────────────────────────────────────────────────

    /// Did anybody get further since the last `take_moved`?
    #[inline]
    pub(in crate::shard) fn has_moved(&self) -> bool {
        !self.moved.is_empty()
    }

    pub(in crate::shard) fn take_moved(&mut self) -> Vec<Addressee> {
        self.moved.drain().collect()
    }

    /// Say it again, though it did not get further.
    pub(in crate::shard) fn touch(&mut self, addressee: Addressee) {
        if self.knows(addressee) {
            self.moved.insert(addressee);
        }
    }

    /// What its places could go on from after a restart.
    ///
    /// All of them up to the same seq: each steps over what another was given,
    /// so that has to be among what the other one has open. Past the last one
    /// finished there is nothing to tell.
    pub(in crate::shard) fn progress(&self, addressee: Addressee) -> Progress {
        let places = || self.of(addressee).filter(|p| p.def.acks);
        let finished = places().map(|p| p.finished).max().unwrap_or(0);
        let too_many = places().filter_map(|p| p.open.iter().nth(OPEN_CAP));
        let cut = too_many.fold(finished, |cut, seq| cut.min(seq - 1));
        let mut known = Progress::default();
        for place in places() {
            let slice = Slice {
                filters: place.def.filters.clone(),
                origin: place.def.origin,
            };
            let done = known.entry(slice).or_default();
            done.top = done.top.max(place.top.min(cut));
            done.open.extend(place.open.iter().take_while(|&seq| seq <= cut));
        }
        for done in known.values_mut() {
            // Twins have the same ones open.
            done.open.sort_unstable();
            done.open.dedup();
        }
        known
    }

    /// Nothing the addressee was given up to here comes again: a client forgets
    /// what it did of it.
    pub(in crate::shard) fn cursor(&self, addressee: Addressee) -> u64 {
        let places = || self.of(addressee).filter(|p| p.def.acks);
        let top = places().map(|p| p.top).max().unwrap_or(0);
        let again = |p: &Place| p.open.first().or(p.recalled.then_some(p.def.start));
        let open = places().filter_map(again).min();
        open.map_or(top, |first| top.min(first - 1))
    }

    // ── Places ──────────────────────────────────────────────────────────

    pub(in crate::shard) fn defs(&self) -> Vec<PlaceDef> {
        self.slots.iter().flatten().map(|p| p.def.clone()).collect()
    }

    /// Their ids are recycled: a deleted consumer leaves nothing.
    pub(in crate::shard) fn forget_consumer(&mut self, consumer: ConsumerId) {
        self.close_all(Addressee::Consumer(consumer));
    }

    pub(in crate::shard) fn keep_queues(&mut self, alive: impl Fn(QueueId) -> bool) {
        let gone = |a: &&Addressee| matches!(a, Addressee::Queue(q) if !alive(*q));
        let gone: Vec<Addressee> = self.by_addressee.keys().filter(gone).copied().collect();
        for addressee in gone {
            self.close_all(addressee);
        }
    }

    /// Forget the places nobody will come back for. `true` when some went.
    /// `oldest`: the first message the store still has.
    ///
    /// One that owes something stays: its siblings stepped over that.
    pub(in crate::shard) fn sweep(&mut self, oldest: u64) -> bool {
        let mut going = Vec::new();
        for siblings in self.by_addressee.values() {
            let mut vacant: Vec<(bool, u64, u32)> = Vec::new();
            for &slot in siblings.slots() {
                let place = self.slots[slot as usize].as_mut();
                let Some(place) = place.filter(|p| p.readers == 0) else {
                    continue;
                };
                place.idle = place.idle.saturating_add(1);
                if place.idle >= 2 {
                    place.open.forget_before(oldest);
                    vacant.push((place.open.first().is_some(), place.top, slot));
                }
            }
            vacant.sort_unstable();
            let settled = vacant.partition_point(|&(owes, ..)| !owes);
            let over = settled.saturating_sub(VACANT_CAP);
            for (n, &(.., slot)) in vacant.iter().enumerate() {
                if n < over || self.is_spare(slot) {
                    going.push(slot);
                }
            }
        }
        for &slot in &going {
            self.close(slot);
        }
        !going.is_empty()
    }

    /// Another instance goes on with the same filter and was given itself all
    /// this one still has open.
    fn is_spare(&self, slot: u32) -> bool {
        let Some(left) = self.slots[slot as usize].as_ref() else {
            return false;
        };
        let first_open = left.open.first().unwrap_or(u64::MAX);
        let last_open = left.open.iter().last().unwrap_or(0);
        self.near(left.def.addressee, &left.def.filters)
            .filter(|p| p.is_twin_of(&left.def.filters, left.def.origin))
            .any(|p| p.readers > 0 && p.def.joined <= first_open && last_open <= p.top)
    }

    fn at(&mut self, id: PlaceId) -> Option<&mut Place> {
        let place = self.slots.get_mut(id.slot as usize)?.as_mut()?;
        (place.def.id == id).then_some(place)
    }

    fn of(&self, addressee: Addressee) -> impl Iterator<Item = &Place> {
        let siblings = self.by_addressee.get(&addressee);
        let slots = siblings.into_iter().flat_map(Siblings::slots);
        slots.filter_map(|&slot| self.slots[slot as usize].as_ref())
    }

    /// Of an addressee's places, every one that admits all that `filters`
    /// does, and some that do not.
    fn near(&self, addressee: Addressee, filters: &Filters) -> impl Iterator<Item = &Place> {
        let siblings = self.by_addressee.get(&addressee);
        let near = siblings.map(|siblings| siblings.near(filters)).unwrap_or_default();
        near.into_iter().filter_map(|slot| self.slots[slot as usize].as_ref())
    }

    /// `def.id` is set here.
    fn open_place(&mut self, mut def: PlaceDef) -> u32 {
        self.births += 1;
        let slot = self.free.pop().unwrap_or(self.slots.len() as u32);
        def.id = PlaceId { slot, birth: self.births };
        self.by_addressee.entry(def.addressee).or_default().add(slot, &def.filters);
        let place = Place {
            top: def.start - 1,
            finished: def.start - 1,
            def,
            readers: 0,
            open: OpenSeqs::default(),
            recalled: false,
            idle: 0,
        };
        match self.slots.get_mut(slot as usize) {
            Some(empty) => *empty = Some(place),
            None => self.slots.push(Some(place)),
        }
        slot
    }

    fn close(&mut self, slot: u32) {
        let Some(place) = self.slots[slot as usize].take() else {
            return;
        };
        self.free.push(slot);
        if let Some(siblings) = self.by_addressee.get_mut(&place.def.addressee) {
            siblings.remove(slot, &place.def.filters);
            if siblings.slots().is_empty() {
                self.by_addressee.remove(&place.def.addressee);
            }
        }
    }

    fn close_all(&mut self, addressee: Addressee) {
        self.moved.remove(&addressee);
        let going = self.by_addressee.remove(&addressee).unwrap_or_default();
        for &slot in going.slots() {
            self.close(slot);
        }
    }
}

#[cfg(test)]
#[path = "ledger_tests.rs"]
mod tests;
