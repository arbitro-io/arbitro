//! Session — what the rest of the broker holds of a connection.
//!
//! The socket belongs to the connection's own tasks (`transport/connection.rs`
//! and `transport/writer.rs`). Everyone else queues frames here, without ever
//! waiting, or asks for the connection to be closed.

use std::sync::atomic::{AtomicU32, AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, OnceLock};

use bytes::Bytes;
use tokio::sync::mpsc;
use tokio::sync::mpsc::error::TrySendError;
use tokio_util::sync::{CancellationToken, DropGuard};

use crate::auth::{Identity, Permission};

/// SEC-6: what a connection may create only so many of.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QuotaKind {
    Stream,
    Consumer,
    Cron,
}

pub struct Session {
    pub id: u64,
    queue: mpsc::Sender<Bytes>,
    closed: CancellationToken,
    /// Who the peer proved to be. Set once, by the handshake: another identity
    /// is another connection.
    identity: OnceLock<Identity>,
    /// By `QuotaKind`.
    created: [AtomicU32; 3],
    /// H10: of the whole broker.
    dropped_frames: Arc<AtomicU64>,
}

impl Session {
    pub(crate) fn new(id: u64, queue: mpsc::Sender<Bytes>, dropped_frames: Arc<AtomicU64>) -> Self {
        Self {
            id,
            queue,
            closed: CancellationToken::new(),
            identity: OnceLock::new(),
            created: Default::default(),
            dropped_frames,
        }
    }

    /// Queue a frame for the peer. `false`: it is lost, and so is the
    /// connection.
    pub fn send(&self, frame: Bytes) -> bool {
        let refused = match self.queue.try_send(frame) {
            Ok(()) => return true,
            Err(refused) => refused,
        };
        // ROB-22: the peer would never know that it missed one.
        if matches!(refused, TrySendError::Full(_)) && !self.is_closed() {
            tracing::warn!(conn_id = self.id, "outbound queue full, closing slow connection");
            self.close();
        }
        self.dropped_frames.fetch_add(1, Relaxed);
        false
    }

    /// The queue itself, for the drain: it asks for room before it builds a
    /// frame.
    pub fn queue(&self) -> mpsc::Sender<Bytes> {
        self.queue.clone()
    }

    /// Nothing more is taken from the peer. It still gets what is queued.
    pub fn close(&self) {
        self.closed.cancel();
    }

    pub fn is_closed(&self) -> bool {
        self.closed.is_cancelled()
    }

    pub async fn closed(&self) {
        self.closed.cancelled().await;
    }

    /// For a task without which there is no connection.
    pub(crate) fn close_on_drop(&self) -> DropGuard {
        self.closed.clone().drop_guard()
    }

    pub fn set_identity(&self, identity: Identity) {
        let _already = self.identity.set(identity);
    }

    /// Nobody was asked who they are: everybody may do everything.
    pub(crate) fn may(&self, needed: Option<Permission>) -> bool {
        match (self.identity.get(), needed) {
            (Some(identity), Some(needed)) => identity.has_permission(needed),
            _ => true,
        }
    }

    /// `false`: it has `limit` of them already (0 = no limit).
    pub(crate) fn count_created(&self, kind: QuotaKind, limit: u32) -> bool {
        let more = |count| (limit == 0 || count < limit).then_some(count + 1);
        self.created[kind as usize].fetch_update(Relaxed, Relaxed, more).is_ok()
    }

    pub(crate) fn count_undone(&self, kind: QuotaKind) {
        let fewer = |count: u32| count.checked_sub(1);
        let _none = self.created[kind as usize].fetch_update(Relaxed, Relaxed, fewer);
    }
}

/// Atomic connection ID generator.
pub struct ConnIdGen {
    next: AtomicU64,
}

impl Default for ConnIdGen {
    fn default() -> Self {
        Self::new()
    }
}

impl ConnIdGen {
    pub fn new() -> Self {
        Self {
            next: AtomicU64::new(1),
        }
    }

    #[inline]
    pub fn next(&self) -> u64 {
        self.next.fetch_add(1, Relaxed)
    }
}
