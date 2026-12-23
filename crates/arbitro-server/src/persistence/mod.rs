//! persistence/ — the files of a broker that are not messages.
//!
//! * `command_log` — a file of records that only grows, for the `catalog`.
//! * `recovery` — what a restart works out from the stored messages.
//! * `shard_marker` — with how many shards the data was written.

pub(crate) mod command_log;
pub(crate) mod recovery;
pub(crate) mod shard_marker;
