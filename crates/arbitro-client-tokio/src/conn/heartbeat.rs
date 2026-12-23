//! Heartbeat watchdog — sends v2 Ping frames and detects dead connections.
//!
//! v2 Ping/Pong are header-only (msg_len = 0).  Server replies immediately
//! with a Pong header.  If no Pong arrives within `cfg.timeout` the session
//! cancellation token is fired, which tears down writer and reader siblings.

use std::sync::atomic::Ordering;
use std::sync::Arc;

use arbitro_proto::action::Action;
use arbitro_proto::v2::header::Header;

use crate::state::Inner;
use crate::transport::frame::{WriteFrame, WriteLease};

/// Heartbeat watchdog task. Every `keep_alive.interval` (30 s by default):
///
/// - Checks whether the last received `Pong` is older than
///   `keep_alive.timeout` (60 s); if so, cancels the session.
/// - Otherwise sends a `Ping` header (16 B inline frame, zero heap alloc).
pub(crate) async fn heartbeat_task(inner: Arc<Inner>, mut lease: WriteLease) {
    let timeout_ns = inner.cfg.keep_alive.timeout.as_nanos() as u64;
    loop {
        tokio::select! {
            biased;
            _ = inner.cancel.cancelled() => return,
            _ = tokio::time::sleep(inner.cfg.keep_alive.interval) => {}
        }
        let now = Inner::now_ns();
        // A reader that stopped on purpose has not seen the Pong either: the
        // application is slow, the connection is not dead.
        if inner.backlog.is_paused() {
            inner.last_pong_ns.store(now, Ordering::Relaxed);
        }
        if now.saturating_sub(inner.last_pong_ns.load(Ordering::Relaxed)) > timeout_ns {
            if let Some(session) = inner.session_cancel.lock().unwrap().as_ref() {
                session.cancel();
            }
            inner.last_pong_ns.store(now, Ordering::Relaxed);
            continue;
        }

        inner.last_ping_ns.store(now, Ordering::Relaxed);
        // A ring full of unsent pings needs no other one.
        let _ = lease.try_send(WriteFrame::inline(&Header::new(Action::Ping.as_u16(), 0, 0)));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{ClientConfig, KeepAlive};
    use crate::transport::frame::{WriteConsumer, WritePool, WRITE_QUEUE_CAP};
    use std::time::Duration;
    use tokio_util::sync::CancellationToken;

    fn watched(interval_ms: u64, timeout_ms: u64) -> (Arc<Inner>, WriteConsumer) {
        let cfg = ClientConfig {
            keep_alive: KeepAlive {
                interval: Duration::from_millis(interval_ms),
                timeout: Duration::from_millis(timeout_ms),
            },
            ..ClientConfig::default()
        };
        let (pool, consumer) = WritePool::new(8, WRITE_QUEUE_CAP);
        let lease = pool.acquire_control().unwrap();
        let (inner, _) = Inner::new(cfg, pool, None);
        *inner.session_cancel.lock().unwrap() = Some(CancellationToken::new());
        tokio::spawn(heartbeat_task(Arc::clone(&inner), lease));
        (inner, consumer)
    }

    fn session(inner: &Inner) -> CancellationToken {
        inner.session_cancel.lock().unwrap().clone().unwrap()
    }

    /// Heartbeat exits cleanly when the cancel token fires.
    #[tokio::test]
    async fn heartbeat_exits_on_cancel() {
        let (pool, _consumer) = WritePool::new(8, WRITE_QUEUE_CAP);
        let lease = pool.acquire_control().unwrap();
        let (inner, _) = Inner::new(ClientConfig::default(), pool, None);
        inner.cancel.cancel();
        tokio::time::timeout(Duration::from_secs(2), heartbeat_task(inner, lease))
            .await
            .expect("still running");
    }

    #[tokio::test]
    async fn a_silent_broker_ends_the_session() {
        let (inner, mut consumer) = watched(5, 20);
        let ended = session(&inner);
        tokio::time::timeout(Duration::from_secs(2), ended.cancelled())
            .await
            .expect("no Pong ever came");
        assert!(consumer.try_recv().is_some(), "it never asked");
        inner.cancel.cancel();
    }

    /// The reader stops while the application is busy, and then it does not
    /// see the Pong. Reconnecting there would deliver the backlog again.
    #[tokio::test]
    async fn a_reader_stopped_on_purpose_is_not_a_dead_connection() {
        let (inner, _consumer) = watched(5, 20);
        let stopped = Arc::clone(&inner);
        let reader = tokio::spawn(async move { stopped.backlog.hold_while(|_| true).await });
        tokio::time::sleep(Duration::from_millis(150)).await;
        assert!(!session(&inner).is_cancelled(), "the session was cut");
        reader.abort();
        inner.cancel.cancel();
    }
}
