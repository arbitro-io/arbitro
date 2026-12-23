//! Room at the connections' writers, and which of them never make any.

use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use arbitro_engine_v2::types::ConnectionId;
use bytes::Bytes;
use tokio::sync::mpsc::error::TrySendError;
use tokio::sync::mpsc::OwnedPermit;

use crate::shard::worker::ActiveBinding;

/// A connection whose writer was found full.
struct Stall {
    conn: ConnectionId,
    since: Instant,
    full: bool,
    moved: bool,
}

pub(in crate::shard) struct Writers {
    /// Cycle after cycle, for as long as its writer takes nothing.
    stalls: Vec<Stall>,
    /// ROB-23: how long that may last. `None` = for ever.
    patience: Option<Duration>,
    /// Told to the command worker, until the snapshot no longer has them.
    lost: Vec<ConnectionId>,
    /// Of `lost`, those it was not told yet.
    news: Vec<ConnectionId>,
}

impl Writers {
    /// `stall_evict_ms`: 0 = never give up on a slow connection.
    pub(super) fn new(stall_evict_ms: u64) -> Self {
        Self {
            stalls: Vec::new(),
            patience: (stall_evict_ms > 0).then(|| Duration::from_millis(stall_evict_ms)),
            lost: Vec::new(),
            news: Vec::new(),
        }
    }

    pub(super) fn sync(&mut self, bindings: &[ActiveBinding]) {
        self.lost
            .retain(|conn| bindings.iter().any(|b| b.connection_id == *conn));
    }

    /// Would `reserve` find room? Notes who is in the way when it would not.
    pub(super) fn has_room(&mut self, b: &ActiveBinding) -> bool {
        if self.is_lost(b) {
            return false;
        }
        let room = b.write_tx.capacity() > 0;
        if !room {
            self.is_full(b.connection_id);
        }
        room
    }

    /// Room for one frame. It is kept until the frame is sent.
    pub(super) fn reserve(&mut self, b: &ActiveBinding) -> Option<OwnedPermit<Bytes>> {
        if self.is_lost(b) {
            return None;
        }
        match b.write_tx.clone().try_reserve_owned() {
            Ok(permit) => {
                if let Some(stall) = self.stall_of(b.connection_id) {
                    stall.moved = true;
                }
                Some(permit)
            }
            Err(TrySendError::Full(_)) => {
                self.is_full(b.connection_id);
                None
            }
            Err(TrySendError::Closed(_)) => {
                self.lose(b.connection_id);
                None
            }
        }
    }

    fn is_lost(&mut self, b: &ActiveBinding) -> bool {
        if !self.lost.is_empty() && self.lost.contains(&b.connection_id) {
            return true;
        }
        let gone = b.write_failed.load(Ordering::Relaxed) || b.write_tx.is_closed();
        if gone {
            self.lose(b.connection_id);
        }
        gone
    }

    fn lose(&mut self, conn: ConnectionId) {
        self.lost.push(conn);
        self.news.push(conn);
    }

    fn stall_of(&mut self, conn: ConnectionId) -> Option<&mut Stall> {
        self.stalls.iter_mut().find(|s| s.conn == conn)
    }

    fn is_full(&mut self, conn: ConnectionId) {
        if let Some(stall) = self.stall_of(conn) {
            stall.full = true;
            return;
        }
        self.stalls.push(Stall {
            conn,
            since: Instant::now(),
            full: true,
            moved: false,
        });
    }

    /// Close the books on a cycle. `true` when some writer was full: nothing
    /// announces that it has room again.
    pub(super) fn settle(&mut self) -> bool {
        if self.stalls.is_empty() {
            return false;
        }
        let some_full = self.stalls.iter().any(|s| s.full);
        // Not in the way of anything any more, or it took something.
        self.stalls.retain(|s| s.full && !s.moved);
        let now = Instant::now();
        let mut given_up = Vec::new();
        for stall in &mut self.stalls {
            stall.full = false;
            let stood = now.duration_since(stall.since);
            if self.patience.is_some_and(|patience| stood >= patience) {
                tracing::warn!(
                    conn_id = stall.conn.0,
                    stall_ms = stood.as_millis() as u64,
                    "delivery writer took nothing for too long, retiring slow connection"
                );
                given_up.push(stall.conn);
            }
        }
        self.stalls.retain(|s| !given_up.contains(&s.conn));
        for conn in given_up {
            self.lose(conn);
        }
        some_full
    }

    /// The connections lost since the last call.
    pub(super) fn news(&mut self) -> std::vec::Drain<'_, ConnectionId> {
        self.news.drain(..)
    }
}
