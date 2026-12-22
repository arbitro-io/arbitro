//! arbitro-common — primitives shared between `arbitro-server`,
//! `arbitro-engine` (kernel migration), and any future driver crates.
//!
//! Contents are deliberately minimal: only pieces that (1) need to be
//! shared across crate boundaries and (2) have no heavy dependencies
//! (no tokio, no server-internal types). This crate MUST stay safe for
//! the engine to depend on — see the engine's dependency bans in
//! `arbitro-engine/.agent/rules/engine.md`.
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
pub mod wheel;

pub use clock::SharedClock;
pub use gate::Gate;
pub use hierarchical_wheel::{HierarchicalTimingWheel, Insert};
pub use id_pool::{IdPool, PoolError, PoolSnapshot};
pub use name_registry::NameRegistry;
pub use wheel::{TimingWheel, WheelEntry, WheelEntryKind};

/// Re-export of the foldhash crate so downstream crates can build
/// HashMaps with the same hasher choice we already pull transitively.
/// Keeps the hash family consistent across NameRegistry, IdempotencyTracker,
/// and any future per-shard structure.
pub use foldhash;
