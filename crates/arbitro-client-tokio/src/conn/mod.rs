//! Connection orchestration — dial → handshake → replay → run → teardown.

pub(crate) mod dial;
pub(crate) mod heartbeat;
pub(crate) mod reconnect;
pub(crate) mod session;
