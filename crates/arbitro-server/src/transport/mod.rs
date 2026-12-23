//! transport/ — TCP-layer state and wire-frame dispatch.
//!
//! * `listener` — accepts connections and holds their tasks.
//! * `connection` — one of them: handshake, frames, rate limit, keepalive.
//! * `dispatch` — carries out what a frame asks for, and answers it.
//! * `writer` — the task that writes to a connection.
//! * `socket` — its two halves, plain or TLS.
//! * `registry` — `ConnectionRegistry`: the connections by id.
//! * `tls` — optional TLS support via `tokio-rustls` (feature `tls`).

pub(crate) mod connection;
mod dispatch;
pub(crate) mod listener;
pub mod registry;
pub(crate) mod socket;
#[cfg(feature = "tls")]
pub mod tls;
mod writer;

pub use registry::ConnectionRegistry;
