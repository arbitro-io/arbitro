//! common/ — shared primitives used across shard, transport and persistence.
//!
//! `Gate` and `NameRegistry` live in the shared `arbitro-common` crate so
//! the kernel drainer can reach for them without depending on
//! `arbitro-server`. They are re-exported here to keep server-internal
//! call sites stable.
//!
//! `Gate` is hand-rolled on `AtomicBool` + `tokio::sync::Notify`, NOT on the
//! kit's `SignalSet`. See its own docs for why: `SignalSet::acquire_async`
//! borrows across an await in a way rust-lang#100013 rejects here.
//!
//! `reply_v2` and `session` remain server-local:
//! - `reply_v2` depends on `crate::transport::ConnectionRegistry`.
//! - `session` depends on `tokio::sync::mpsc` (banned inside the engine).

pub mod reply_v2;
pub mod session;
pub mod silent_drops;

pub use silent_drops::SilentDrops;

pub use arbitro_common::{Gate, NameRegistry};
pub use reply_v2::{send_error_v2, send_rep_ok_v2};
pub use session::{ConnIdGen, Session};
