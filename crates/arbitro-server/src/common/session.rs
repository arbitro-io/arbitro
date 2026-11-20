//! Session — per-connection transport handle.
//!
//! Each connection owns a dedicated async writer task that drains an
//! MPSC channel of pre-encoded `Bytes` frames and calls `write_all`
//! on `OwnedWriteHalf`. All send paths (dispatch, drain, keepalive) are
//! non-blocking `try_send` — backpressure drops the frame if the per-conn
//! queue is full, preventing deadlocks in the shared tokio runtime.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::sync::Arc;

use bytes::Bytes;
use tokio::sync::mpsc;

/// Outbound frame queue capacity per connection.
pub const CONN_WRITE_CAP: usize = 4096;

/// Per-connection transport handle. NOT lifecycle — engine owns that.
pub struct Session {
    /// Sender half of the per-connection frame queue. Non-blocking
    /// `try_send` pushes frames; the writer task drains them.
    pub write_tx: mpsc::Sender<Bytes>,
    /// Last activity timestamp (epoch-millis since UNIX_EPOCH) — for
    /// idle timeout / keepalive. **F8**: AtomicU64 instead of `Instant`
    /// so `touch()` doesn't need to take the registry mutex; readers
    /// (idle sweep + keepalive sweep) load with Relaxed.
    pub last_activity: AtomicU64,
    /// **M8**: writer feedback — set to `true` by the writer task when
    /// `write_all` hits an I/O error. The drain path reads this with
    /// `Relaxed` to detect dead connections before wasting frames into
    /// the channel. Shared via `Arc` so the writer task can outlive the
    /// session map entry during shutdown races.
    pub write_failed: Arc<AtomicBool>,
    /// **M8**: total frames successfully written to the socket. The
    /// writer task increments after each `write_all` success. Used for
    /// observability and back-pressure detection (compare with frames
    /// enqueued via `try_send`).
    pub frames_written: Arc<AtomicU64>,
    /// Who this connection authenticated as. Written once, by the handshake,
    /// immediately after credentials are accepted; never mutated afterwards
    /// (there is no re-auth — credential rotation means reconnecting).
    ///
    /// This is the authorization seam. A per-action permission check is
    /// `registry.identity(conn_id)` inside the `match action` in
    /// `transport::dispatch_v2` — which already holds `conn_id` and the
    /// registry, so no signature anywhere needs to change. `Arc` so readers
    /// clone a pointer, not a `Vec<Permission>`, while holding the map lock.
    pub identity: Arc<crate::auth::Identity>,
    /// Fired when the registry drops the session (eviction, idle, slow
    /// consumer, Disconnect): the read loop stops reading frames on it.
    pub closed: Arc<SessionClosed>,
}

/// One-shot close signal from the registry to a connection's read loop.
#[derive(Default)]
pub struct SessionClosed {
    flag: AtomicBool,
    notify: tokio::sync::Notify,
}

impl SessionClosed {
    pub fn close(&self) {
        self.flag.store(true, std::sync::atomic::Ordering::Release);
        // One waiter (the read loop): notify_one keeps the permit if it is not parked yet.
        self.notify.notify_one();
    }

    pub fn is_closed(&self) -> bool {
        self.flag.load(std::sync::atomic::Ordering::Acquire)
    }

    pub async fn wait(&self) {
        while !self.is_closed() {
            self.notify.notified().await;
        }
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
