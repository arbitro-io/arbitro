//! The task that writes what is queued for a connection.

use std::io;
use std::pin::pin;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use tokio::io::AsyncWriteExt;
use tokio::sync::mpsc;

use crate::common::Session;
use crate::transport::socket::ConnWriter;

/// Small frames already queued leave together in one write of up to this size.
const COALESCE_BYTES: usize = 64 * 1024;
/// From this size on, copying a frame costs more than its own write.
const WRITE_ALONE_BYTES: usize = 16 * 1024;

/// Write until the session is closed. What was queued by then still goes out,
/// if the peer takes it within `linger`.
pub(super) async fn run(
    queued: mpsc::Receiver<Bytes>,
    socket: ConnWriter,
    session: Arc<Session>,
    linger: Duration,
) {
    // Without its writer there is no connection, however this ends.
    let _hang_up = session.close_on_drop();
    let patience = async {
        session.closed().await;
        tokio::time::sleep(linger).await;
    };
    tokio::select! {
        biased;
        written = write_all_queued(queued, socket, &session) => if let Err(e) = written {
            tracing::debug!(conn_id = session.id, error = %e, "socket write failed");
        },
        () = patience => {
            tracing::info!(conn_id = session.id, "the peer did not take what was left for it");
        }
    }
}

async fn write_all_queued(
    mut queued: mpsc::Receiver<Bytes>,
    mut socket: ConnWriter,
    session: &Session,
) -> io::Result<()> {
    let mut buf = Vec::new();
    let mut closed = pin!(session.closed());
    loop {
        let frame = tokio::select! {
            biased;
            () = &mut closed, if !queued.is_closed() => {
                queued.close();
                continue;
            }
            frame = queued.recv() => frame,
        };
        let Some(first) = frame else { break };
        write_queued(first, &mut queued, &mut socket, &mut buf).await?;
    }
    socket.shutdown().await
}

/// Write `first` and everything queued behind it.
async fn write_queued(
    first: Bytes,
    queued: &mut mpsc::Receiver<Bytes>,
    socket: &mut ConnWriter,
    buf: &mut Vec<u8>,
) -> io::Result<()> {
    let mut next = Some(first);
    while let Some(frame) = next {
        let alone = frame.len() >= WRITE_ALONE_BYTES;
        if !buf.is_empty() && (alone || buf.len() + frame.len() > COALESCE_BYTES) {
            socket.write_all(buf).await?;
            buf.clear();
        }
        next = queued.try_recv().ok();
        // Nothing to join it with: no copy.
        if alone || (buf.is_empty() && next.is_none()) {
            socket.write_all(&frame).await?;
        } else {
            buf.extend_from_slice(&frame);
        }
    }
    if !buf.is_empty() {
        socket.write_all(buf).await?;
        buf.clear();
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::transport::socket::connected;
    use tokio::io::AsyncReadExt;

    fn session() -> (Arc<Session>, mpsc::Receiver<Bytes>) {
        let (queue, queued) = mpsc::channel(32);
        (Arc::new(Session::new(1, queue, Arc::default())), queued)
    }

    /// Joined, written alone or split across writes, the peer reads the bytes
    /// in the order they were queued, those before the close included.
    #[tokio::test]
    async fn a_closed_connection_gets_every_byte_that_was_queued() {
        let (mut peer, socket) = connected().await;
        let (session, queued) = session();
        let sizes = [1, WRITE_ALONE_BYTES, 9, WRITE_ALONE_BYTES - 1, 5]
            .into_iter()
            .chain([WRITE_ALONE_BYTES - 1; 5])
            .chain([COALESCE_BYTES + 1, 3]);
        let mut expected = Vec::new();
        for (i, size) in sizes.enumerate() {
            let frame = Bytes::from(vec![i as u8 + 1; size]);
            expected.extend_from_slice(&frame);
            assert!(session.send(frame));
        }
        session.close();

        let writing = run(queued, socket, Arc::clone(&session), Duration::from_secs(5));
        let mut wire = Vec::new();
        let ((), read) = tokio::join!(writing, peer.read_to_end(&mut wire));
        assert_eq!(read.unwrap(), expected.len());
        assert!(wire == expected);
        assert!(!session.send(Bytes::from_static(b"late")));
    }

    #[tokio::test]
    async fn a_peer_that_reads_nothing_is_left_when_its_time_is_up() {
        let (_peer, socket) = connected().await;
        let (session, queued) = session();
        for _ in 0..32 {
            assert!(session.send(Bytes::from(vec![0; 1 << 20])));
        }
        session.close();
        let writing = run(queued, socket, session, Duration::from_millis(50));
        let ended = tokio::time::timeout(Duration::from_secs(5), writing).await;
        assert!(ended.is_ok(), "the writer waits for ever");
    }
}
