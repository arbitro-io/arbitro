//! Single-writer transport task — generic over `AsyncWrite`, drains the
//! kit Mpsc consumer with `recv_async` + `try_recv`.

use arbitro_proto::action::Action;
use arbitro_proto::v2::header::Header;
use arbitro_proto::wire::system::DisconnectAction;
use tokio::io::{AsyncWrite, AsyncWriteExt};
use tokio_util::sync::CancellationToken;
use zerocopy::IntoBytes;

use crate::error::ClientError;
use crate::transport::frame::{WriteConsumer, WriteFrame};

/// Writer unit tests.
#[cfg(test)]
#[allow(clippy::items_after_test_module)]
mod tests {
    use super::*;
    use crate::transport::frame::{WritePool, INLINE_CAP, WRITE_QUEUE_CAP};
    use bytes::Bytes;
    use tokio::io::AsyncReadExt;
    use tokio::net::TcpListener;

    /// Three inline frames arrive at the reader in the same order they were enqueued.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn single_writer_drains_in_order() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let (pool, mut consumer) = WritePool::new(4, WRITE_QUEUE_CAP);
        let mut producer = pool.acquire().unwrap();

        // Enqueue 3 fixed payloads (pad inline arrays with zeros after content).
        let chunks: &[&[u8]] = &[b"aaa", b"bbbbb", b"cc"];
        let total: usize = chunks.iter().map(|c| c.len()).sum();
        for chunk in chunks {
            let mut data = [0u8; INLINE_CAP];
            data[..chunk.len()].copy_from_slice(chunk);
            producer
                .try_send(WriteFrame::Inline(data, chunk.len() as u16))
                .unwrap();
        }

        // Accept the write side.
        let accept_h = tokio::spawn(async move { listener.accept().await.unwrap().0 });
        let client = tokio::net::TcpStream::connect(addr).await.unwrap();
        let (_, mut write_half) = client.into_split();
        let mut server_read = accept_h.await.unwrap();

        let cancel = CancellationToken::new();
        let cancel2 = cancel.clone();
        tokio::spawn(async move {
            writer_task(&mut consumer, &mut write_half, cancel2)
                .await
                .ok();
        });

        let mut buf = vec![0u8; total];
        server_read.read_exact(&mut buf).await.unwrap();
        cancel.cancel();

        assert_eq!(&buf[0..3], b"aaa");
        assert_eq!(&buf[3..8], b"bbbbb");
        assert_eq!(&buf[8..10], b"cc");
    }

    /// Joined, written alone or split across writes, the bytes are the queue's.
    #[tokio::test]
    async fn joined_frames_keep_their_order_and_bytes() {
        let (pool, mut consumer) = WritePool::new(4, WRITE_QUEUE_CAP);
        let mut producer = pool.acquire().unwrap();
        let sizes = [1, WRITE_ALONE_BYTES, 9, WRITE_ALONE_BYTES - 1, 5]
            .into_iter()
            .chain([WRITE_ALONE_BYTES - 1; 5])
            .chain([COALESCE_BYTES + 1, 3]);
        let mut expected = Vec::new();
        for (i, size) in sizes.enumerate() {
            let frame = Bytes::from(vec![i as u8 + 1; size]);
            expected.extend_from_slice(&frame);
            producer.try_send(WriteFrame::Mono(frame)).unwrap();
        }
        drop(producer);
        pool.close();

        let mut wire = Vec::new();
        writer_task(&mut consumer, &mut wire, CancellationToken::new())
            .await
            .unwrap();
        assert!(wire == expected);
    }

    #[test]
    fn the_goodbye_is_a_whole_frame() {
        let mut expected = [0; 24];
        (expected[0], expected[1], expected[4]) = (0x05, 0x06, 8);
        assert_eq!(disconnect_frame(), expected);
    }
}

/// Small frames already queued leave together in one write of up to this size.
const COALESCE_BYTES: usize = 64 * 1024;
/// From this size on, copying a frame costs more than its own write.
const WRITE_ALONE_BYTES: usize = 16 * 1024;

pub(crate) async fn writer_task<W: AsyncWrite + Unpin>(
    consumer: &mut WriteConsumer,
    w: &mut W,
    cancel: CancellationToken,
) -> Result<(), ClientError> {
    let mut buf = Vec::with_capacity(COALESCE_BYTES);
    loop {
        let first = tokio::select! {
            biased;
            _ = cancel.cancelled() => return Ok(()),
            frame = consumer.recv_async() => frame,
        };
        let Some(first) = first else {
            return Ok(());
        };
        write_queued(first, consumer, w, &mut buf).await?;
    }
}

/// Write `first` and everything queued behind it.
async fn write_queued<W: AsyncWrite + Unpin>(
    first: WriteFrame,
    consumer: &mut WriteConsumer,
    w: &mut W,
    buf: &mut Vec<u8>,
) -> Result<(), ClientError> {
    let mut next = Some(first);
    while let Some(frame) = next {
        let bytes = frame.as_slice();
        let alone = bytes.len() >= WRITE_ALONE_BYTES;
        if !buf.is_empty() && (alone || buf.len() + bytes.len() > COALESCE_BYTES) {
            w.write_all(buf).await?;
            buf.clear();
        }
        if alone {
            w.write_all(bytes).await?;
        } else {
            buf.extend_from_slice(bytes);
        }
        next = consumer.try_recv();
    }
    if !buf.is_empty() {
        w.write_all(buf).await?;
        buf.clear();
    }
    Ok(())
}

pub(crate) fn disconnect_frame() -> Vec<u8> {
    let body = DisconnectAction { reason_code: 0.into(), _pad: [0; 6] };
    let header = Header::new(Action::Disconnect.as_u16(), size_of_val(&body) as u32, 0);
    [header.as_bytes(), body.as_bytes()].concat()
}
