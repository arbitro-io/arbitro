mod test_helper;
use test_helper::{raw_connection, read_frame, receive, TestServer, TestServerBuilder};

use bytes::Bytes;
use std::time::{Duration, Instant};

use arbitro_client_tokio::{ClientError, Message};
use arbitro_proto::error::ErrorCode;

#[tokio::test(flavor = "multi_thread")]
async fn delayed_publish_arrives_after_delay() {
    let dir = tempfile::tempdir().unwrap();
    let dir_str = dir.path().to_str().unwrap();

    let mut server = TestServerBuilder::new().data_dir(dir_str).spawn().await;
    let client = server.connect().await;

    // Create stream + consumer.
    let resp = client
        .create_stream(b"delayed_test", b"delayed_test.evt", 0, 0, 0, 1, 0, 0, 0, 0)
        .await
        .unwrap();
    let stream_id = TestServer::parse_id(&resp);

    let resp = client
        .create_consumer(
            stream_id,
            b"delayed_worker",
            b"delayed_worker",
            b"",
            10,
            1,
            0,
            0,
            0,
            0,
        )
        .await
        .unwrap();
    let consumer_id = TestServer::parse_id(&resp);

    let mut handle = client.subscribe(stream_id, consumer_id, b"").await.unwrap();

    let delay_ms = 400u64;
    let publish_time = Instant::now();

    client
        .publish_delayed(
            stream_id,
            b"delayed_test.evt",
            Bytes::from_static(b"hello-delayed"),
            delay_ms,
        )
        .await
        .expect("publish_delayed should succeed");

    let msg = tokio::time::timeout(Duration::from_secs(10), handle.recv())
        .await
        .expect("message should arrive after the delay")
        .expect("channel should be open");

    let elapsed = publish_time.elapsed();
    // The bound is the delay itself, not the delay minus slack. A tolerance
    // here would hide exactly the defect this test exists to catch: a delay
    // that matures early because it was rounded onto a coarse scheduling
    // grid. Late is acceptable and unbounded above; early is not acceptable
    // at all, because the caller asked for the delay in order to get it.
    assert!(
        elapsed >= Duration::from_millis(delay_ms),
        "message arrived {:?} after a {}ms delay — a delay must never \
         mature early",
        elapsed,
        delay_ms
    );
    assert_eq!(&msg.payload()[..], b"hello-delayed");

    msg.ack();
    server.shutdown().await;
}

/// The broker is stopped before the message is due, and starts after.
#[tokio::test(flavor = "multi_thread")]
async fn delayed_publish_survives_broker_restart() {
    let dir = tempfile::tempdir().unwrap();
    let dir_str = dir.path().to_str().unwrap();

    let delay = Duration::from_millis(1_000);
    let due;
    {
        let mut server = TestServerBuilder::new().data_dir(dir_str).spawn().await;
        let client = server.connect().await;

        // Create stream.
        let resp = client
            .create_stream(b"delayed_restart", b"delayed_restart.evt", 0, 0, 0, 1, 0, 0, 0, 0)
            .await
            .unwrap();
        let stream_id = TestServer::parse_id(&resp);

        client
            .publish_delayed(
                stream_id,
                b"delayed_restart.evt",
                Bytes::from_static(b"survive-restart"),
                delay.as_millis() as u64,
            )
            .await
            .expect("publish_delayed should succeed");
        due = tokio::time::Instant::now() + delay;
        client.close();
        server.shutdown().await;
    }
    tokio::time::sleep_until(due).await;

    {
        let mut server = TestServerBuilder::new().data_dir(dir_str).spawn().await;
        let client = server.connect().await;

        // Re-resolve the stream (metadata survived via command log).
        let resp = client.list_streams(0, 1000).await.unwrap();
        let stream_id = TestServer::find_stream_id(&resp, b"delayed_restart")
            .expect("stream should survive restart");

        // Create a fresh consumer + subscribe.
        let resp = client
            .create_consumer(
                stream_id,
                b"delayed_restart_c",
                b"delayed_restart_c",
                b"",
                10,
                1,
                0,
                0,
                0,
                0,
            )
            .await
            .unwrap();
        let consumer_id = TestServer::parse_id(&resp);

        let mut handle = client.subscribe(stream_id, consumer_id, b"").await.unwrap();

        // The matured delayed message should have been caught up on restart
        // and is now in the main store, so it should be delivered.
        let msg = tokio::time::timeout(Duration::from_secs(5), handle.recv())
            .await
            .expect("delayed message should arrive after restart")
            .expect("channel should be open");

        assert_eq!(&msg.payload()[..], b"survive-restart");
        msg.ack();

        server.shutdown().await;
    }
}

// ===================================================================
// Audit #9: the delayed path must enforce the same idempotency window
// and DiscardPolicy::New quota pre-check as the immediate publish path.
// ===================================================================

/// A duplicate msg-id DELAYED publish must be deduped at publish time —
/// exactly one copy matures and is delivered, and the id is recorded in
/// the stream's dedup window (an immediate publish with the same id is
/// rejected too). Pre-fix, the delayed path skipped the window entirely:
/// both copies matured and were delivered.
///
/// The reference client's `publish_delayed` never sends a msg_id, so the
/// PUB-DELAYED frame is built raw in-test (what a foreign client sends).
#[tokio::test(flavor = "multi_thread")]
async fn delayed_publish_duplicate_msg_id_is_deduped() {
    use arbitro_proto::v2::ingress::pub_delayed_frame::PubDelayedFrame;
    use tokio::io::AsyncWriteExt;

    let dir = tempfile::tempdir().unwrap();
    let dir_str = dir.path().to_str().unwrap();

    let mut server = TestServerBuilder::new().data_dir(dir_str).spawn().await;
    let client = server.connect().await;

    let stream_id = TestServer::parse_id(
        &client
            .create_stream(
                b"delay_dedup",
                b"delay_dedup.>",
                0,
                0,
                0,
                1,
                0,
                0,
                0,
                /*window_ms*/ 60_000,
            )
            .await
            .unwrap(),
    );
    let consumer_id = TestServer::parse_id(
        &client
            .create_consumer(stream_id, b"dd_c", b"dd_c", b"", 100, 1, 0, 0, 5000, 0)
            .await
            .unwrap(),
    );
    let mut handle = client.subscribe(stream_id, consumer_id, b"").await.unwrap();

    // Raw socket: the same delayed frame TWICE (same msg_id).
    let subject: &[u8] = b"delay_dedup.evt";
    let msg_id: &[u8] = b"delayed-dup-1";
    let payload: &[u8] = b"only-once";
    let delay_ms = 400u64;
    let size = PubDelayedFrame::wire_size(subject.len(), msg_id.len(), payload.len());

    let mut sock = raw_connection(&server.addr).await;
    for seq in 1..=2u64 {
        let mut frame = vec![0u8; size];
        PubDelayedFrame::encode_into(
            &mut frame, seq, stream_id, 0, 0, subject, msg_id, payload, delay_ms,
        );
        sock.write_all(&frame).await.expect("write delayed frame");
    }
    for _ in 0..2 {
        read_frame(&mut sock).await.expect("an answer to each");
    }

    // The id is recorded at publish time, not at maturation: an immediate
    // publish with the same id is rejected.
    let err = client
        .publish_wait_with_id(
            stream_id,
            subject,
            msg_id,
            Bytes::from_static(b"immediate-dup"),
        )
        .await
        .expect_err("delayed publish must record its msg-id in the dedup window");
    assert!(
        matches!(
            err,
            ClientError::Broker {
                code: ErrorCode::IdempotencyDuplicate
            }
        ),
        "expected IdempotencyDuplicate, got {err:?}"
    );

    // Exactly ONE copy matures and is delivered, without its msg-id metadata.
    let got = receive(&mut handle, 1).await;
    let got: Vec<Bytes> = got.iter().map(Message::payload).collect();
    assert_eq!(got, [payload]);

    drop(sock);
    server.shutdown().await;
}

/// A DELAYED publish to a full DiscardPolicy::New (discard=1) stream must
/// be rejected with StreamFull at publish time, exactly like the immediate
/// path. Pre-fix, the delayed path skipped the quota pre-check and the
/// message matured into the full stream.
///
/// Semantics note: the quota is evaluated against the store's occupancy at
/// PUBLISH time (mirror of the immediate path). Maturation itself does not
/// re-check — that gap is documented in ROBUSTNESS_AUDIT.md.
#[tokio::test(flavor = "multi_thread")]
async fn delayed_publish_respects_discard_new_quota() {
    let dir = tempfile::tempdir().unwrap();
    let dir_str = dir.path().to_str().unwrap();

    let mut server = TestServerBuilder::new().data_dir(dir_str).spawn().await;
    let client = server.connect().await;

    // discard=1 (DiscardPolicy::New), max_msgs=2.
    let stream_id = TestServer::parse_id(
        &client
            .create_stream(
                b"delay_quota",
                b"delay_quota.k",
                /*max_msgs*/ 2,
                0,
                0,
                1,
                0,
                0,
                /*discard*/ 1,
                0,
            )
            .await
            .unwrap(),
    );

    // Fill the stream to its quota with immediate publishes.
    for i in 0..2u8 {
        client
            .publish_wait(stream_id, b"delay_quota.k", Bytes::from(vec![i]))
            .await
            .expect("filling publish under quota must succeed");
    }

    // Over-quota DELAYED publish must be rejected at publish time.
    let err = client
        .publish_delayed(
            stream_id,
            b"delay_quota.k",
            Bytes::from_static(b"over-quota-delayed"),
            500,
        )
        .await
        .expect_err("delayed publish into a full discard=1 stream must be rejected");
    assert!(
        matches!(
            err,
            ClientError::Broker {
                code: ErrorCode::StreamFull
            }
        ),
        "expected StreamFull, got {err:?}"
    );

    // The delay==0 fast path of PublishDelayed must enforce it too.
    let err = client
        .publish_delayed(
            stream_id,
            b"delay_quota.k",
            Bytes::from_static(b"over-quota-immediate"),
            0,
        )
        .await
        .expect_err("delay=0 publish into a full discard=1 stream must be rejected");
    assert!(
        matches!(
            err,
            ClientError::Broker {
                code: ErrorCode::StreamFull
            }
        ),
        "expected StreamFull on the delay=0 path, got {err:?}"
    );

    server.shutdown().await;
}

/// A nack waits in the timing wheel of its shard, a delayed publish in its
/// journal. Several delays, for a wheel that rounds to whole ticks is right
/// about some of them.
#[tokio::test(flavor = "multi_thread")]
async fn nack_delay_never_redelivers_early() {
    let case = nack_delay_case;
    tokio::join!(case(40), case(300), case(1_000), case(1_200));
}

async fn nack_delay_case(delay_ms: u64) {
    let mut server = TestServerBuilder::new().spawn().await;
    let client = server.connect().await;

    let resp = client
        .create_stream(b"nackdelay", b"nackdelay.evt", 0, 0, 0, 1, 0, 0, 0, 0)
        .await
        .unwrap();
    let stream_id = TestServer::parse_id(&resp);

    // ack_wait of 30s so an ack timeout cannot be mistaken for the delay
    // firing: anything arriving inside the window came from the wheel.
    let resp = client
        .create_consumer(
            stream_id, b"nd_worker", b"nd_worker", b"", 100, 1, 0, 0, 30_000, 0,
        )
        .await
        .unwrap();
    let consumer_id = TestServer::parse_id(&resp);

    let mut handle = client.subscribe(stream_id, consumer_id, b"").await.unwrap();

    client
        .publish_wait(stream_id, b"nackdelay.evt", Bytes::from_static(b"retry-me"))
        .await
        .expect("publish");

    let first = tokio::time::timeout(Duration::from_secs(4), handle.recv())
        .await
        .expect("first delivery must arrive")
        .expect("channel open");

    // Taken immediately before the nack, so it can only under-report the
    // elapsed time — never flatter the broker.
    let nacked_at = Instant::now();
    first.nack_delay(delay_ms as u32);

    let again = tokio::time::timeout(Duration::from_secs(10), handle.recv())
        .await
        .expect("the nacked message must be redelivered after the delay")
        .expect("channel open");
    let observed = nacked_at.elapsed();
    assert_eq!(&again.payload()[..], b"retry-me");
    assert!(
        observed >= Duration::from_millis(delay_ms),
        "redelivery at {observed:?} is inside the {delay_ms}ms delay"
    );
    again.ack();

    server.shutdown().await;
}
