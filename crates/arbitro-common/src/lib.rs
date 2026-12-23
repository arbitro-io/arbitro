//! arbitro-common — primitives shared between `arbitro-server` and any
//! future driver crates, with no server-internal types.
//!
//! It depends on the engine for its ID types, so the engine never depends on it.
//!
//! Currently extracted:
//! - `gate::Gate` — drain-delivery doorbell (`AtomicBool` + `Notify`, 0% CPU idle).
//! - `name_registry::NameRegistry` — wire ID ↔ sequential engine ID map.
//!
//! Intentionally **not** extracted (still in `arbitro-server/src/common/`):
//! - `reply` — depends on `crate::transport::ConnectionRegistry`.
//! - `session` — depends on `tokio::sync::mpsc` (banned in engine).

pub mod clock;
pub mod gate;
pub mod hierarchical_wheel;
pub mod id_pool;
pub mod name_registry;
pub mod progress;
pub mod wheel;

pub use clock::SharedClock;
pub use gate::Gate;
pub use hierarchical_wheel::{HierarchicalTimingWheel, Insert};
pub use id_pool::{IdPool, PoolError, PoolSnapshot};
pub use name_registry::NameRegistry;
pub use progress::{Done, Progress, Slice};
pub use wheel::TimingWheel;

/// Re-export of the foldhash crate so downstream crates can build
/// HashMaps with the same hasher choice we already pull transitively.
/// Keeps the hash family consistent across NameRegistry, IdempotencyTracker,
/// and any future per-shard structure.
pub use foldhash;
