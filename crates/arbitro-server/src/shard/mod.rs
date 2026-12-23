//! A shard: the streams that share a store, and the two tasks that serve them.
//!
//! * The **command worker** owns the engine. It takes commands and keeps what
//!   was given to whom.
//! * The **drain** reads the store and gives messages to subscribers.
//!
//! They share atomics and a snapshot (`shared`), and talk over two rings: the
//! drain's notices one way, `drain_events` the other. Publishers write to the
//! store themselves and release the shard's `Gate`.
//!
//! * `router`, `handle`, `command`: how the rest of the broker reaches a shard.
//!   `append` is how a message gets into it, `traffic` how many did.
//! * `worker`: the command worker, split over `acks`, `subscriptions`,
//!   `handlers`, `deliveries`, `snapshot`, `timers`, `retention`, `lifecycle`.
//! * `place`: where a subscriber stands in the store. `ledger` is the command
//!   worker's side of it, `drain` the other. `outbox` keeps them in order.
//! * `accumulator`, `consumer_subjects`: what the drain batches and counts.
//! * `idempotency`: the publish ids seen, per stream.

pub mod accumulator;
mod acks;
mod append;
pub mod command;
pub mod consumer_subjects;
mod deliveries;
mod drain;
mod drain_events;
pub mod handle;
mod handlers;
pub mod idempotency;
mod ledger;
mod lifecycle;
pub(crate) mod list_cache;
mod open_seqs;
mod outbox;
mod place;
mod retention;
pub mod router;
pub mod shared;
mod siblings;
mod snapshot;
mod subscriptions;
mod timers;
mod traffic;
mod worker;

pub use handle::ShardHandle;
pub use router::ShardRouter;
pub use traffic::Traffic;
