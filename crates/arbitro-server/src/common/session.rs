//! Session — what the rest of the broker holds of a connection.
//!
//! The socket belongs to the connection's own tasks (`transport/connection.rs`
//! and `transport/writer.rs`). Everyone else queues frames here, once there is
//! room for them, or asks for the connection to be closed.

use std::sync::atomic::{AtomicU32, AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, OnceLock};

use bytes::Bytes;
use tokio::sync::mpsc::error::TrySendError;
use tokio::sync::{mpsc, AcquireError, OwnedSemaphorePermit, Semaphore};
use tokio_util::sync::{CancellationToken, DropGuard};

use crate::auth::{Identity, Permission};

/// Frames of acks and nacks of a connection that wait in the shards.
const MAX_UNFINISHED_ACKS: usize = 16;

/// For one of them. Dropped when the shard is done with it.
pub type AckRoom = OwnedSemaphorePermit;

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
    unfinished_acks: Arc<Semaphore>,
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
            unfinished_acks: Arc::new(Semaphore::new(MAX_UNFINISHED_ACKS)),
            created: Default::default(),
            dropped_frames,
        }
    }

    /// Queue the last words for the peer. `false`: there was no room, and it
    /// hears nothing.
    pub fn send(&self, frame: Bytes) -> bool {
        let sent = self.offer(frame).is_ok();
        if !sent {
            self.dropped_frames.fetch_add(1, Relaxed);
        }
        sent
    }

    /// Queue a frame, or get it back: nothing fits until the peer has read
    /// some.
    #[inline]
    pub fn offer(&self, frame: Bytes) -> Result<(), Bytes> {
        self.queue.try_send(frame).map_err(TrySendError::into_inner)
    }

    /// ROB-22: whoever got its frame back waits here, or the peer would never
    /// know that it missed one. `false`: the connection is over.
    pub async fn send_in_turn(&self, frame: Bytes) -> bool {
        self.queue.send(frame).await.is_ok()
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

    /// Waits while the shards are behind with what this connection acked, or
    /// it could fill their queues and their memory alone.
    pub(crate) async fn room_for_acks(&self) -> Result<AckRoom, AcquireError> {
        Arc::clone(&self.unfinished_acks).acquire_owned().await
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[tokio::test]
    async fn a_connection_waits_when_the_shards_are_behind_with_its_acks() {
        let session = Session::new(1, mpsc::channel(1).0, Arc::default());
        let room = || tokio::time::timeout(Duration::from_millis(20), session.room_for_acks());
        let mut unfinished = Vec::new();
        for _ in 0..MAX_UNFINISHED_ACKS {
            unfinished.push(room().await.expect("there is room").unwrap());
        }
        assert!(room().await.is_err());
        unfinished.pop();
        assert!(room().await.is_ok());
    }
}
