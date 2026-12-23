//! Segments by number. A segment keeps its number for life, so removing one
//! never renumbers the records that point at the others.

use std::collections::VecDeque;

pub(crate) struct Numbered<T> {
    /// Number of `slots[0]`.
    first: u32,
    slots: VecDeque<Option<T>>,
}

impl<T> Default for Numbered<T> {
    fn default() -> Self {
        Self {
            first: 0,
            slots: VecDeque::new(),
        }
    }
}

impl<T> Numbered<T> {
    #[inline]
    fn slot(&self, number: u32) -> Option<usize> {
        number.checked_sub(self.first).map(|i| i as usize)
    }

    /// The number the next `push` will take.
    #[inline]
    pub fn next(&self) -> u32 {
        self.first + self.slots.len() as u32
    }

    pub fn push(&mut self, item: T) {
        self.slots.push_back(Some(item));
    }

    #[inline]
    pub fn get(&self, number: u32) -> Option<&T> {
        self.slots.get(self.slot(number)?)?.as_ref()
    }

    #[inline]
    pub fn get_mut(&mut self, number: u32) -> Option<&mut T> {
        let i = self.slot(number)?;
        self.slots.get_mut(i)?.as_mut()
    }

    pub fn iter(&self) -> impl Iterator<Item = (u32, &T)> {
        (self.first..)
            .zip(&self.slots)
            .filter_map(|(number, slot)| Some((number, slot.as_ref()?)))
    }

    /// Take one out. Its number is not used again.
    pub fn remove(&mut self, number: u32) -> Option<T> {
        let i = self.slot(number)?;
        let item = self.slots.get_mut(i)?.take();
        while matches!(self.slots.front(), Some(None)) {
            self.slots.pop_front();
            self.first += 1;
        }
        item
    }

    /// Remove all; numbering goes on.
    pub fn clear(&mut self) {
        self.first = self.next();
        self.slots.clear();
    }
}

impl<T: Default> Numbered<T> {
    /// `number` is the last one or the one after it: segments only grow.
    #[inline]
    pub fn get_or_default(&mut self, number: u32) -> &mut T {
        if self.next() <= number {
            self.grow_to(number);
        }
        let i = (number - self.first) as usize;
        self.slots[i].get_or_insert_with(T::default)
    }

    #[cold]
    fn grow_to(&mut self, number: u32) {
        if self.slots.is_empty() {
            self.first = number;
        }
        while self.next() <= number {
            self.slots.push_back(None);
        }
    }
}
