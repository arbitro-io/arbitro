//! What shard, transport and persistence share.
//!
//! `Gate` and `NameRegistry` live in `arbitro-common`, which knows nothing of
//! a server. They are re-exported here. `Gate` does not use the kit's
//! `SignalSet`; its own docs say why.

#[cfg(any(feature = "tls", feature = "cluster-tls"))]
pub(crate) mod pem;
pub mod session;

pub use arbitro_common::{Gate, NameRegistry};
pub use session::{ConnIdGen, Session};
