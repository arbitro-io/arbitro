//! How far a consumer got: what a restarted broker goes on from.

use std::collections::HashMap;
use std::sync::Arc;

/// One thing a consumer asks for.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Slice {
    /// Sorted, without repeats. Empty = everything.
    pub filters: Arc<[Vec<u8>]>,
    /// First seq its deliver policy allowed.
    pub origin: u64,
}

/// How much of a slice is finished: everything up to `top` but for `open`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Done {
    pub top: u64,
    /// In order, none past `top`.
    pub open: Vec<u64>,
}

impl Done {
    pub fn up_to(top: u64) -> Self {
        Self { top, open: Vec::new() }
    }

    /// Everything up to here is finished, without exception.
    pub fn floor(&self) -> u64 {
        self.open.first().map_or(self.top, |first| first - 1)
    }

    /// Does it say more than `other`? What is finished stays finished, so of
    /// two notes about the same slice the later one does.
    pub fn is_past(&self, other: &Self) -> bool {
        (self.top, other.open.len()) > (other.top, self.open.len())
    }
}

pub type Progress = HashMap<Slice, Done, foldhash::fast::FixedState>;

/// Note `done` for `slice`, unless more is known already.
pub fn advance(progress: &mut Progress, slice: Slice, done: Done) {
    let known = progress.entry(slice).or_default();
    if done.is_past(known) {
        *known = done;
    }
}
