//! transport/ — TCP-layer state and wire-frame dispatch.
//!
//! * `listener` — accepts connections and holds their tasks.
//! * `connection` — one of them: handshake, frames, rate limit, keepalive.
//! * `writer` — the task that writes to it.
//! * `socket` — its two halves, plain or TLS.
//! * `registry` — `ConnectionRegistry`: the connections by id.
//! * `dispatch_v2` — parse v2 wire frames and route them to the shard router.
//! * `publish` — publish frames: quota, dedup, append.
//! * `tls` — optional TLS support via `tokio-rustls` (feature `tls`).

pub(crate) mod connection;
pub mod dispatch_v2;
pub(crate) mod listener;
mod publish;
pub mod registry;
pub mod rules;
pub(crate) mod socket;
#[cfg(feature = "tls")]
pub mod tls;
mod writer;

pub use registry::ConnectionRegistry;
