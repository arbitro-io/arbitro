//! shard/ — drain thread + command thread per shard, **zero Mutex**.
//!
//! * `command` — owned command types crossing the mpsc boundary.
//! * `drain` — reactive linear-walk drain cycle (atomics + snapshot).
//! * `drain_probe` — zero-cost drain observability (monomorph at spawn).
//! * `handle` — async `ShardHandle` (tx + unpark).
//! * `handlers` — command handler implementations (ack, subscribe, admin).
//! * `retention` — what a stream may keep, and freeing the rest.
//! * `router` — `ShardRouter` spawns shard threads and routes by stream_id.
//! * `shared` — lock-free shared state (SharedCounters, SnapshotSwap).
//! * `worker` — `DrainWorker` (pure drain) + `CommandWorker` (owns engine).

pub mod accumulator;
pub mod ack_floor;
pub mod command;
pub mod consumer_subjects;
pub(crate) mod credit_exit;
pub mod drain;
pub mod drain_events;
pub mod drain_probe;
pub(crate) mod ff_floor;
pub mod handle;
pub mod handlers;
pub mod idempotency;
pub(crate) mod retention;
pub mod router;
pub mod shared;
pub mod worker;

pub use handle::ShardHandle;
pub use router::ShardRouter;
pub use worker::{CommandWorker, DrainWorker};
