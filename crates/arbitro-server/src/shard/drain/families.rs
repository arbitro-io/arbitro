//! The places of each addressee, seen as one. There may be thousands: what a
//! message or a cycle wants to know of all of them, it does not ask of each.

use std::collections::HashMap;

use crate::shard::place::{Addressee, PlaceDef};
use crate::shard::siblings::Siblings;

#[derive(Default)]
struct Family {
    places: Siblings,
    lines: Vec<u32>,
    /// Slots of the places that saw the message of `pass`.
    seen: Vec<u32>,
    pass: u64,
}

#[derive(Default)]
pub(super) struct Families(HashMap<Addressee, Family, foldhash::fast::FixedState>);

impl Families {
    pub fn add(&mut self, def: &PlaceDef) {
        let family = self.0.entry(def.addressee).or_default();
        family.places.add(def.id.slot, &def.filters);
    }

    pub fn remove(&mut self, def: &PlaceDef) {
        let Some(family) = self.0.get_mut(&def.addressee) else {
            return;
        };
        family.places.remove(def.id.slot, &def.filters);
        if family.places.slots().is_empty() {
            self.0.remove(&def.addressee);
        }
    }

    pub fn forget_lines(&mut self) {
        self.0.values_mut().for_each(|family| family.lines.clear());
    }

    /// `binding` is the first on its line that reads at a place of `who`.
    pub fn add_line(&mut self, who: Addressee, binding: u32) {
        self.0.entry(who).or_default().lines.push(binding);
    }

    /// Of the bindings that read at the places of `who`, one for each line. The
    /// others have room when it has: they share a writer and a window.
    #[inline]
    pub fn lines(&self, who: Addressee) -> &[u32] {
        self.0.get(&who).map_or(&[], |family| &family.lines)
    }

    /// The places of `who` that `saw` the message of this `pass`: it is asked
    /// once, and only of those that may admit `subject`.
    pub fn seen(
        &mut self,
        who: Addressee,
        pass: u64,
        subject: &[u8],
        mut saw: impl FnMut(u32) -> bool,
    ) -> &[u32] {
        let family = self.0.entry(who).or_default();
        if std::mem::replace(&mut family.pass, pass) != pass {
            family.seen.clear();
            let seen = &mut family.seen;
            family.places.near_subject(subject, |slot| seen.extend(saw(slot).then_some(slot)));
        }
        &family.seen
    }
}
