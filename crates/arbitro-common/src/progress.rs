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

/// Per slice, up to where everything it admits is finished.
pub type Progress = HashMap<Slice, u64, foldhash::fast::FixedState>;

/// Note `done` for `slice`, unless more is known already: what is finished
/// stays finished.
pub fn advance(progress: &mut Progress, slice: Slice, done: u64) {
    let known = progress.entry(slice).or_default();
    *known = done.max(*known);
}
