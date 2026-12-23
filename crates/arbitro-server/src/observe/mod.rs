//! What the broker tells whoever runs it.
//!
//! * `survey`: what it holds now. The other modules only write it down.
//! * `summary`: in the log, at the start and every now and then.
//! * `metrics`, `health`: over HTTP, served by `http`.
//! * `dump`: in a file, on `SIGUSR1`.

pub(crate) mod dump;
pub(crate) mod health;
mod http;
pub(crate) mod metrics;
pub(crate) mod summary;
mod survey;
