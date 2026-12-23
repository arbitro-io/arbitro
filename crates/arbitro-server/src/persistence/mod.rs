//! persistence/ — durable metadata and recovery.
//!
//! * `command_log` — append-only metadata command log (raft-compatible).
//! * `cursor_persist` — periodic `CMD_CURSOR_UPDATE` writer (consumer
//!   ack cursors survive full restarts).
//! * `recovery` — `ReplayApplier` re-dispatches logged commands into shards.
//! * `durable_file` — replacing a file whole or not at all.
//! * `shard_marker` — with how many shards the data was written.

pub mod command_log;
pub mod cursor_persist;
pub(crate) mod durable_file;
pub mod recovery;
pub(crate) mod shard_marker;
