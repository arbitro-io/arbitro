//! What went through the engine. Level 0 (leaf).
//!
//! The one permitted form of observability on the hot path: only the engine
//! adds, with `Relaxed`, and anyone may read.

use std::sync::atomic::AtomicU64;

/// Messages since the engine started. On a cache line of its own: whoever
/// reads it must not slow the engine down.
#[derive(Debug, Default)]
#[repr(align(64))]
pub struct EngineMetrics {
    /// Once per copy: a redelivery counts again.
    pub delivered: AtomicU64,
    pub acked: AtomicU64,
    /// Acks of what was not in flight, or not any more.
    pub ack_not_found: AtomicU64,
    pub nacked: AtomicU64,
    pub nack_not_found: AtomicU64,
}
const _: () = assert!(core::mem::size_of::<EngineMetrics>() == 64);
