// L17: stylistic clippy lints the project accepts crate-wide. Drain /
// router / accumulator builder signatures are intentionally wide (they
// thread scratch buffers + counters + shared state), and the F37
// list-cache type was chosen for cache locality over `type` alias
// readability. The redundant_pattern_matching call site already exists
// for clarity in the disconnect flow.
#![allow(clippy::too_many_arguments)]
#![allow(clippy::type_complexity)]
#![allow(clippy::doc_overindented_list_items)]
#![allow(clippy::ptr_arg)]
#![allow(clippy::redundant_pattern_matching)]

//! arbitro-server — sharded, single-writer message broker.
//!
//! Module layout:
//!
//! * `common/`      — `Gate` and the session of a connection.
//! * `transport/`   — connections, and what their frames ask for.
//! * `catalog/`     — creating and deleting streams and consumers, and what
//!   the next start has to know of them.
//! * `persistence/` — files, and what is worked out from them at the start.
//! * `shard/`       — `ShardRouter`, `ShardHandle` and the two workers of a
//!   shard.
//! * `delayed/`     — messages published for later.
//! * `observe/`     — log summary, `/metrics`, `/health`, diagnostic dump.
//! * `config`, `logging` — what the environment says.
//! * `server`       — `ArbitroServer`: put together, started, stopped.

pub mod auth;
pub mod banner;
pub(crate) mod catalog;
#[cfg(feature = "cluster")]
pub mod cluster;
pub mod common;
pub mod config;
pub mod cron;
pub mod delayed;
pub mod lifecycle_trace;
pub mod logging;
mod observe;
pub mod persistence;
pub mod server;
pub mod shard;
pub mod transport;

// ── Compat re-exports ─────────────────────────────────────────────────────
// Keep the old `arbitro_server::{router,command}::*` paths alive for tests and
// benches without forcing a rename cascade.
pub mod router {
    pub use crate::shard::router::ShardRouter;
    /// Back-compat alias for the old `Server` name.
    pub use crate::shard::router::ShardRouter as Server;
}
pub mod command {
    pub use crate::shard::command::*;
}

pub use config::{Config, FsyncPolicy};
pub use observe::health::check as healthcheck;
pub use server::ArbitroServer;
pub use shard::router::ShardRouter;
/// Back-compat alias — old name for `ShardRouter`.
pub use shard::router::ShardRouter as Server;
pub use transport::ConnectionRegistry;
