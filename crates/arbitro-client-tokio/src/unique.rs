//! Ids that no other process gives either.

use std::collections::hash_map::RandomState;
use std::hash::{BuildHasher, Hasher};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::OnceLock;

/// A number the system drew for this process, and a counter.
pub(crate) fn unique_id() -> String {
    static RUN: OnceLock<u64> = OnceLock::new();
    static NEXT: AtomicU64 = AtomicU64::new(1);
    let run = RUN.get_or_init(|| RandomState::new().build_hasher().finish());
    format!("{run:x}-{}", NEXT.fetch_add(1, Ordering::Relaxed))
}
