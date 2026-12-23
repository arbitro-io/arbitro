//! Messages published for later. They wait in a journal of their own, and
//! enter their stream when they are due: only then do they have a seq.
//!
//! * `journal`: what waits, by when it is due.
//! * `log`: the same on disk, so that it outlives the broker.
//! * `maturation`: the task that moves them into their stream.

mod journal;
mod log;
pub(crate) mod maturation;
#[cfg(test)]
mod tests;

pub use journal::{DelayedAppendError, DelayedJournal};
pub use maturation::stamp_now_ms;

/// The one journal of the broker, for publishers and the maturation task.
pub type SharedDelayedJournal = std::sync::Arc<parking_lot::Mutex<DelayedJournal>>;
