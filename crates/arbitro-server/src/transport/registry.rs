//! ConnectionRegistry — the connections of the broker, by id.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use foldhash::fast::FixedState;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

use arbitro_proto::lifecycle::LifeCycle;

pub use crate::common::session::QuotaKind;
use crate::common::session::{ConnIdGen, Session};
use crate::config::Config;
use crate::transport::socket::ConnWriter;
use crate::transport::writer;

/// With less room than this a connection is closed for being slow before it
/// had a chance.
const MIN_WRITE_BUFFER_CAP: usize = 16;

/// Clone-friendly — backed by Arc.
#[derive(Clone)]
pub struct ConnectionRegistry {
    inner: Arc<Inner>,
}

struct Inner {
    sessions: parking_lot::Mutex<HashMap<u64, Arc<Session>, FixedState>>,
    conn_id_gen: ConnIdGen,
    /// H10: frames for connections that had no room or were just closed.
    dropped_frames: Arc<AtomicU64>,
    write_buffer_cap: usize,
    linger: Duration,
    /// SEC-6: per connection, 0 = no limit.
    max_streams: u32,
    max_consumers: u32,
    max_crons: u32,
}

impl ConnectionRegistry {
    pub fn new(config: &Config) -> Self {
        Self {
            inner: Arc::new(Inner {
                sessions: parking_lot::Mutex::default(),
                conn_id_gen: ConnIdGen::new(),
                dropped_frames: Arc::default(),
                write_buffer_cap: config.write_buffer_cap.max(MIN_WRITE_BUFFER_CAP),
                linger: config.shutdown_timeout,
                max_streams: config.max_streams_per_conn,
                max_consumers: config.max_consumers_per_conn,
                max_crons: config.max_crons_per_conn,
            }),
        }
    }

    /// A new connection, and the task that writes to it: it ends once the
    /// connection was hung up on.
    pub fn register(&self, socket: ConnWriter) -> (Arc<Session>, JoinHandle<()>) {
        let inner = &self.inner;
        let (queue, queued) = mpsc::channel(inner.write_buffer_cap);
        let id = inner.conn_id_gen.next();
        let session = Arc::new(Session::new(id, queue, Arc::clone(&inner.dropped_frames)));
        let writing = writer::run(queued, socket, Arc::clone(&session), inner.linger);
        inner.sessions.lock().insert(id, Arc::clone(&session));
        (session, tokio::spawn(writing))
    }

    /// `None`: it is gone.
    pub fn session(&self, conn_id: u64) -> Option<Arc<Session>> {
        self.inner.sessions.lock().get(&conn_id).cloned()
    }

    /// Hang up on a connection. Its own task does the rest.
    pub fn close(&self, conn_id: u64) {
        if let Some(session) = self.inner.sessions.lock().get(&conn_id) {
            session.close();
        }
    }

    /// Forget a connection that is over.
    pub fn remove(&self, conn_id: u64) {
        if let Some(session) = self.inner.sessions.lock().remove(&conn_id) {
            session.close();
        }
    }

    /// Number of connections.
    pub fn active_count(&self) -> usize {
        self.inner.sessions.lock().len()
    }

    /// H10: how many outbound frames were dropped since the broker started.
    pub fn dropped_frames(&self) -> u64 {
        self.inner.dropped_frames.load(Relaxed)
    }

    /// Count one more `kind` for `conn_id`. `false`: it has all it may have,
    /// or it is gone.
    pub fn check_and_incr_quota(&self, conn_id: u64, kind: QuotaKind) -> bool {
        let limit = match kind {
            QuotaKind::Stream => self.inner.max_streams,
            QuotaKind::Consumer => self.inner.max_consumers,
            QuotaKind::Cron => self.inner.max_crons,
        };
        let sessions = self.inner.sessions.lock();
        sessions.get(&conn_id).is_some_and(|session| session.count_created(kind, limit))
    }

    /// Give back a unit reserved by [`Self::check_and_incr_quota`] when the
    /// creation it was reserved for did not happen.
    ///
    /// Without this a rejected create still burns quota, so a connection that
    /// retries a malformed request — or simply re-joins an existing queue on
    /// every worker restart — eventually gets spurious quota errors for
    /// creates that would otherwise be fine.
    pub fn release_quota(&self, conn_id: u64, kind: QuotaKind) {
        if let Some(session) = self.inner.sessions.lock().get(&conn_id) {
            session.count_undone(kind);
        }
    }

    /// Queue a small fixed-size frame. One allocation: `Bytes` has no inline
    /// representation.
    #[inline]
    pub fn send_inline(&self, conn_id: u64, data: &[u8]) -> bool {
        self.send_bytes(conn_id, Bytes::copy_from_slice(data))
    }

    /// Queue a frame, see [`Session::send`].
    #[inline]
    pub fn send_bytes(&self, conn_id: u64, frame: Bytes) -> bool {
        let sessions = self.inner.sessions.lock();
        sessions.get(&conn_id).is_some_and(|session| session.send(frame))
    }
}

impl LifeCycle for ConnectionRegistry {
    fn on_init(&mut self) {}

    /// Whoever is left did not go in time.
    fn on_shutdown(&mut self) {
        let left = std::mem::take(&mut *self.inner.sessions.lock());
        for session in left.values() {
            session.close();
        }
        if !left.is_empty() {
            tracing::warn!(connections = left.len(), "connections cut off by the shutdown");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::transport::socket::connected;

    fn registry(config: Config) -> ConnectionRegistry {
        ConnectionRegistry::new(&config)
    }

    /// The shards have clones of the registry before the server is set up.
    #[tokio::test]
    async fn a_frame_without_room_is_counted_and_closes_the_connection() {
        let registry = registry(Config::default().write_buffer_cap(0));
        let clone = registry.clone();
        let (_peer, writer) = connected().await;
        let (session, _writing) = registry.register(writer);
        // The writer task does not run in between: nothing is taken out.
        let sent = (0..).take_while(|_| clone.send_bytes(session.id, Bytes::from_static(b"x")));
        assert_eq!(sent.count(), MIN_WRITE_BUFFER_CAP);
        assert_eq!((registry.dropped_frames(), session.is_closed()), (1, true));
    }

    #[tokio::test]
    async fn a_connection_creates_up_to_its_quota() {
        let mut config = Config::default();
        (config.max_streams_per_conn, config.max_crons_per_conn) = (1, 0);
        let registry = registry(config);
        let (_peer, writer) = connected().await;
        let (session, _writing) = registry.register(writer);
        let take = |kind| registry.check_and_incr_quota(session.id, kind);
        assert!(take(QuotaKind::Stream) && !take(QuotaKind::Stream));
        registry.release_quota(session.id, QuotaKind::Stream);
        assert!(take(QuotaKind::Stream));
        assert!((0..2000).all(|_| take(QuotaKind::Cron)), "0 is no limit");
        registry.remove(session.id);
        assert!(!take(QuotaKind::Cron), "nobody is left to count for");
    }
}
