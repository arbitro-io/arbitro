mod test_helper;
use test_helper::{receive, TestServer, TestServerBuilder};

use arbitro_client_tokio::{BatchEntry, Client, ClientError};
use arbitro_proto::error::ErrorCode;
use bytes::Bytes;

// ── Helpers ────────────────────────────────────────────────────────────────

fn is_duplicate(err: &ClientError) -> bool {
    matches!(
        err,
        ClientError::Broker {
            code: ErrorCode::IdempotencyDuplicate
        }
    )
}

// ═══════════════════════════════════════════════════════════════════════════
// Single publish
// ═══════════════════════════════════════════════════════════════════════════

/// Stream created with `idempotency_window_ms = 0` (the default).
/// Two publishes with the same msg_id must both succeed — the feature
/// is fully opt-in.
#[tokio::test(flavor = "multi_thread")]
async fn stream_without_window_allows_duplicates() {
    let mut server = TestServerBuilder::new().spawn().await;
    let client = server.connect().await;

    let resp = client
        .create_stream(
            b"plain", b"k.a", 0, 0, 0, 1, 0, 0, 0, /*idempotency_window_ms*/ 0,
        )
        .await
        .unwrap();
    let stream_id = TestServer::parse_id(&resp);

    client
        .publish_wait_with_id(stream_id, b"k.a", b"msg-1", Bytes::from_static(b"v1"))
        .await
        .expect("first publish should succeed");
    client
        .publish_wait_with_id(stream_id, b"k.a", b"msg-1", Bytes::from_static(b"v1"))
        .await
        .expect("second publish must also succeed when window=0");
    server.shutdown().await;
}

/// Stream created with `idempotency_window_ms > 0`. Second publish
/// of the same msg_id within the window is rejected with
/// `ErrorCode::IdempotencyDuplicate`.
#[tokio::test(flavor = "multi_thread")]
async fn stream_with_window_rejects_duplicate_msg_id() {
    let mut server = TestServerBuilder::new().spawn().await;
    let client = server.connect().await;

    let resp = client
        .create_stream(
            b"dedup", b"k.a", 0, 0, 0, 1, 0, 0, 0, /*window_ms*/ 60_000,
        )
        .await
        .unwrap();
    let stream_id = TestServer::parse_id(&resp);

    client
        .publish_wait_with_id(stream_id, b"k.a", b"msg-1", Bytes::from_static(b"v1"))
        .await
        .expect("first publish");
    let err = client
        .publish_wait_with_id(stream_id, b"k.a", b"msg-1", Bytes::from_static(b"v1-prime"))
        .await
        .expect_err("duplicate must be rejected");
    assert!(
        is_duplicate(&err),
        "expected IdempotencyDuplicate, got {err:?}",
    );
    server.shutdown().await;
}

/// Even on an idempotent stream, a publish with EMPTY msg_id is never
/// deduped — opt-in is per-message. Repeating an empty-id publish
/// must succeed every time.
#[tokio::test(flavor = "multi_thread")]
async fn empty_msg_id_is_never_deduped() {
    let mut server = TestServerBuilder::new().spawn().await;
    let client = server.connect().await;

    let resp = client
        .create_stream(b"dedup2", b"k.x", 0, 0, 0, 1, 0, 0, 0, 60_000)
        .await
        .unwrap();
    let stream_id = TestServer::parse_id(&resp);

    // Three identical publishes with NO msg_id — all three must land.
    for _ in 0..3 {
        client
            .publish_wait(stream_id, b"k.x", Bytes::from_static(b"v"))
            .await
            .expect("empty-id publish must always succeed");
    }
    server.shutdown().await;
}

/// Distinct msg_ids on the same stream don't collide.
#[tokio::test(flavor = "multi_thread")]
async fn different_msg_ids_are_independent() {
    let mut server = TestServerBuilder::new().spawn().await;
    let client = server.connect().await;

    let resp = client
        .create_stream(b"dedup3", b"k", 0, 0, 0, 1, 0, 0, 0, 60_000)
        .await
        .unwrap();
    let stream_id = TestServer::parse_id(&resp);

    client
        .publish_wait_with_id(stream_id, b"k", b"id-a", Bytes::from_static(b"a"))
        .await
        .expect("id-a accepted");
    client
        .publish_wait_with_id(stream_id, b"k", b"id-b", Bytes::from_static(b"b"))
        .await
        .expect("id-b accepted (different id)");
    client
        .publish_wait_with_id(stream_id, b"k", b"id-c", Bytes::from_static(b"c"))
        .await
        .expect("id-c accepted (different id)");
    server.shutdown().await;
}

/// Two streams, one with dedup, one without. The dedup state on the
/// idempotent stream must not bleed into the plain stream.
#[tokio::test(flavor = "multi_thread")]
async fn two_streams_isolated_one_with_one_without() {
    let mut server = TestServerBuilder::new().spawn().await;
    let client = server.connect().await;

    let dedup_id = TestServer::parse_id(
        &client
            .create_stream(b"with_dedup", b"a.>", 0, 0, 0, 1, 0, 0, 0, 60_000)
            .await
            .unwrap(),
    );
    let plain_id = TestServer::parse_id(
        &client
            .create_stream(b"no_dedup", b"b.>", 0, 0, 0, 1, 0, 0, 0, 0)
            .await
            .unwrap(),
    );

    // First publish to dedup stream — accepted.
    client
        .publish_wait_with_id(dedup_id, b"a.x", b"shared-id", Bytes::from_static(b"v1"))
        .await
        .expect("dedup first publish");

    // Same msg_id on the plain stream — must be accepted (different stream).
    client
        .publish_wait_with_id(plain_id, b"b.x", b"shared-id", Bytes::from_static(b"v1"))
        .await
        .expect("plain stream is not deduped");

    // Repeat on plain — still accepted.
    client
        .publish_wait_with_id(plain_id, b"b.x", b"shared-id", Bytes::from_static(b"v2"))
        .await
        .expect("plain stream accepts duplicates");

    // Repeat on dedup — must be rejected.
    let err = client
        .publish_wait_with_id(dedup_id, b"a.x", b"shared-id", Bytes::from_static(b"v2"))
        .await
        .expect_err("dedup stream rejects duplicate");
    assert!(
        is_duplicate(&err),
        "expected IdempotencyDuplicate, got {err:?}"
    );
    server.shutdown().await;
}

/// After delete + recreate, the dedup state for a stream is reset.
/// (The new stream gets a fresh stream_id, and the tracker keys on
/// `(StreamId, hash)` so old entries cannot collide.)
#[tokio::test(flavor = "multi_thread")]
async fn delete_and_recreate_clears_dedup_state() {
    let mut server = TestServerBuilder::new().spawn().await;
    let client = server.connect().await;

    let resp = client
        .create_stream(b"recycle", b"k", 0, 0, 0, 1, 0, 0, 0, 60_000)
        .await
        .unwrap();
    let first_id = TestServer::parse_id(&resp);

    client
        .publish_wait_with_id(first_id, b"k", b"reused", Bytes::from_static(b"v1"))
        .await
        .expect("first publish");

    client.delete_stream(b"recycle").await.expect("delete");

    let resp = client
        .create_stream(b"recycle", b"k", 0, 0, 0, 1, 0, 0, 0, 60_000)
        .await
        .unwrap();
    let second_id = TestServer::parse_id(&resp);

    // The reused msg_id must be accepted on the fresh stream.
    client
        .publish_wait_with_id(second_id, b"k", b"reused", Bytes::from_static(b"v2"))
        .await
        .expect("recreated stream starts with empty dedup state");
    server.shutdown().await;
}

// ═══════════════════════════════════════════════════════════════════════════
// Batch publish — atomic all-or-nothing dedup
// ═══════════════════════════════════════════════════════════════════════════

/// A batch where every entry has a unique msg_id lands in full.
#[tokio::test(flavor = "multi_thread")]
async fn batch_with_all_unique_ids_succeeds() {
    let mut server = TestServerBuilder::new().spawn().await;
    let client = server.connect().await;

    let stream_id = TestServer::parse_id(
        &client
            .create_stream(b"batch_uniq", b"batch_uniq.>", 0, 0, 0, 1, 0, 0, 0, 60_000)
            .await
            .unwrap(),
    );

    let entries = [
        BatchEntry::with_msg_id(b"k", b"b-1", Bytes::from_static(b"v1")),
        BatchEntry::with_msg_id(b"k", b"b-2", Bytes::from_static(b"v2")),
        BatchEntry::with_msg_id(b"k", b"b-3", Bytes::from_static(b"v3")),
    ];
    client
        .publish_batch_wait(stream_id, &entries)
        .await
        .expect("unique-id batch must succeed");
    server.shutdown().await;
}

/// A batch whose entries collide with previously-recorded msg_ids on
/// the same stream is rejected wholesale.
#[tokio::test(flavor = "multi_thread")]
async fn batch_with_duplicate_from_prior_publish_is_rejected() {
    let mut server = TestServerBuilder::new().spawn().await;
    let client = server.connect().await;

    let stream_id = TestServer::parse_id(
        &client
            .create_stream(b"batch_dup", b"k", 0, 0, 0, 1, 0, 0, 0, 60_000)
            .await
            .unwrap(),
    );

    // Seed the dedup window with one id.
    client
        .publish_wait_with_id(stream_id, b"k", b"seeded", Bytes::from_static(b"seed"))
        .await
        .expect("seed");

    let entries = [
        BatchEntry::with_msg_id(b"k", b"new-1", Bytes::from_static(b"v1")),
        BatchEntry::with_msg_id(b"k", b"seeded", Bytes::from_static(b"collides")),
        BatchEntry::with_msg_id(b"k", b"new-2", Bytes::from_static(b"v2")),
    ];
    let err = client
        .publish_batch_wait(stream_id, &entries)
        .await
        .expect_err("batch with a colliding id must be rejected");
    assert!(
        is_duplicate(&err),
        "expected IdempotencyDuplicate, got {err:?}"
    );

    // After the rejection, the OTHER ids in the batch must NOT have
    // been recorded — we can publish them individually and they land.
    client
        .publish_wait_with_id(stream_id, b"k", b"new-1", Bytes::from_static(b"v1-retry"))
        .await
        .expect("non-colliding id must remain unrecorded after batch rejection");
    client
        .publish_wait_with_id(stream_id, b"k", b"new-2", Bytes::from_static(b"v2-retry"))
        .await
        .expect("non-colliding id must remain unrecorded after batch rejection");
    server.shutdown().await;
}

/// A batch containing two entries with the SAME msg_id is rejected
/// (the second entry collides with the first within the same batch).
#[tokio::test(flavor = "multi_thread")]
async fn batch_with_internal_duplicate_is_rejected() {
    let mut server = TestServerBuilder::new().spawn().await;
    let client = server.connect().await;

    let stream_id = TestServer::parse_id(
        &client
            .create_stream(b"batch_internal", b"batch_internal.>", 0, 0, 0, 1, 0, 0, 0, 60_000)
            .await
            .unwrap(),
    );

    let entries = [
        BatchEntry::with_msg_id(b"k", b"twin", Bytes::from_static(b"v1")),
        BatchEntry::with_msg_id(b"k", b"twin", Bytes::from_static(b"v2")),
    ];
    let err = client
        .publish_batch_wait(stream_id, &entries)
        .await
        .expect_err("batch with internal twin id must be rejected");
    assert!(
        is_duplicate(&err),
        "expected IdempotencyDuplicate, got {err:?}"
    );
    server.shutdown().await;
}

// ═══════════════════════════════════════════════════════════════════════════
// Cross-restart contract
// ═══════════════════════════════════════════════════════════════════════════

/// T9. Idempotency dedup state is rebuilt from the journal on restart.
/// The msg_id is stored as a header in the extended payload layout
/// (HAS_HEADERS flag) and recovered by scanning the store on boot.
/// Re-publishing the same msg_id after restart must be REJECTED.
#[tokio::test(flavor = "multi_thread")]
async fn cross_restart_dedup_survives() {
    let dir = tempfile::tempdir().unwrap();
    let dir_str = dir.path().to_str().unwrap();

    // ── First boot: publish with a msg_id, confirm dedup rejects it ──
    {
        let mut server = TestServerBuilder::new().data_dir(dir_str).spawn().await;
        let client = server.connect().await;

        let resp = client
            .create_stream(b"persistent", b"k", 0, 0, 0, 1, 0, 0, 0, 60_000)
            .await
            .unwrap();
        let stream_id = TestServer::parse_id(&resp);

        client
            .publish_wait_with_id(stream_id, b"k", b"cross-id", Bytes::from_static(b"v1"))
            .await
            .expect("first publish must succeed");

        // Within the same session, the duplicate must be rejected.
        let err = client
            .publish_wait_with_id(stream_id, b"k", b"cross-id", Bytes::from_static(b"v1-dup"))
            .await
            .expect_err("duplicate within same session");
        assert!(is_duplicate(&err));

        server.shutdown().await;
    }

    // ── Second boot: same data_dir (metadata + journal restored) ─────
    {
        let mut server = TestServerBuilder::new().data_dir(dir_str).spawn().await;
        let client = server.connect().await;

        // The stream should exist (metadata restored from command log).
        let resp = client.list_streams(0, 1000).await.unwrap();
        assert_eq!(
            TestServer::stream_count(&resp),
            1,
            "stream must survive restart"
        );

        let stream_id = TestServer::find_stream_id(&resp, b"persistent")
            .expect("must find stream by name after restart");

        // The same msg_id must be REJECTED — dedup state was rebuilt
        // from the journal on startup.
        let err = client
            .publish_wait_with_id(stream_id, b"k", b"cross-id", Bytes::from_static(b"v2"))
            .await
            .expect_err(
                "cross-restart dedup must reject duplicate; the broker \
                 rebuilds the idempotency tracker from the journal",
            );
        assert!(
            is_duplicate(&err),
            "expected IdempotencyDuplicate after restart, got {err:?}"
        );

        // A NEW msg_id must still be accepted.
        client
            .publish_wait_with_id(stream_id, b"k", b"fresh-id", Bytes::from_static(b"v3"))
            .await
            .expect("new msg_id must be accepted after restart");

        server.shutdown().await;
    }
}

/// On a stream with dedup enabled, mixing entries WITH and WITHOUT
/// msg_id is allowed. The empty-id entries are never deduped; the
/// id-bearing ones are. A duplicate in only the id-bearing entries
/// is rejected; a "duplicate" empty-id is fine because there's no
/// id to track.
#[tokio::test(flavor = "multi_thread")]
async fn batch_mixed_id_and_no_id_entries() {
    let mut server = TestServerBuilder::new().spawn().await;
    let client = server.connect().await;

    let stream_id = TestServer::parse_id(
        &client
            .create_stream(b"batch_mixed", b"k", 0, 0, 0, 1, 0, 0, 0, 60_000)
            .await
            .unwrap(),
    );

    // First batch — three id-bearing entries, two no-id entries.
    let first = [
        BatchEntry::with_msg_id(b"k", b"m-1", Bytes::from_static(b"a")),
        BatchEntry::new(b"k", Bytes::from_static(b"x")),
        BatchEntry::with_msg_id(b"k", b"m-2", Bytes::from_static(b"b")),
        BatchEntry::new(b"k", Bytes::from_static(b"y")),
        BatchEntry::with_msg_id(b"k", b"m-3", Bytes::from_static(b"c")),
    ];
    client
        .publish_batch_wait(stream_id, &first)
        .await
        .expect("mixed batch first attempt should land");

    // Second batch — same no-id entries (must be allowed), distinct ids.
    let second = [
        BatchEntry::new(b"k", Bytes::from_static(b"x-again")),
        BatchEntry::with_msg_id(b"k", b"m-4", Bytes::from_static(b"d")),
        BatchEntry::new(b"k", Bytes::from_static(b"y-again")),
    ];
    client
        .publish_batch_wait(stream_id, &second)
        .await
        .expect("empty-id entries are never deduped, fresh ids accepted");

    // Third batch — reuses one of the original ids → must be rejected.
    let third = [
        BatchEntry::new(b"k", Bytes::from_static(b"z")),
        BatchEntry::with_msg_id(b"k", b"m-1", Bytes::from_static(b"replay")),
    ];
    let err = client
        .publish_batch_wait(stream_id, &third)
        .await
        .expect_err("batch with replayed id must be rejected");
    assert!(
        is_duplicate(&err),
        "expected IdempotencyDuplicate, got {err:?}"
    );
    server.shutdown().await;
}

// ═══════════════════════════════════════════════════════════════════════════
// Consumer delivery — headers stripping & cross-restart with consumer
// ═══════════════════════════════════════════════════════════════════════════

/// When a message is published with a msg_id (idempotency enabled), the
/// broker stores the id as an internal header in the extended payload layout
/// (HAS_HEADERS flag). The consumer must receive ONLY the user payload —
/// the internal headers/metadata must be stripped before delivery.
#[tokio::test(flavor = "multi_thread")]
async fn delivery_with_headers_strips_metadata() {
    let mut server = TestServerBuilder::new().spawn().await;
    let client = server.connect().await;

    let resp = client
        .create_stream(
            b"strip_hdr",
            b"k.a",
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
        .unwrap();
    let stream_id = TestServer::parse_id(&resp);

    let resp = client
        .create_consumer(
            stream_id, b"strip_c", b"strip_c", b"", 100u16, 1u8,     // AckPolicy::Explicit
            0u8,     // DeliverPolicy::All
            0u8,     // DeliverMode::default
            5000u32, // ack_wait_ms
            0u64,
        )
        .await
        .unwrap();
    let consumer_id = TestServer::parse_id(&resp);
    let mut handle = client.subscribe(stream_id, consumer_id, b"").await.unwrap();

    // Publish with a msg_id — triggers HAS_HEADERS extended payload internally.
    client
        .publish_wait_with_id(
            stream_id,
            b"k.a",
            b"test-msg-id",
            Bytes::from_static(b"hello world"),
        )
        .await
        .expect("publish with msg_id");

    // Consumer must receive only the user payload, not the extended blob.
    let msg = tokio::time::timeout(std::time::Duration::from_secs(3), handle.recv())
        .await
        .expect("message should arrive within 3s")
        .expect("subscription open");

    assert_eq!(
        msg.payload().as_ref(),
        b"hello world",
        "consumer must receive only the user payload without HAS_HEADERS metadata"
    );
    msg.ack();
    server.shutdown().await;
}

/// All that one connection publishes is prepared in the same buffer, whatever
/// its kind and size: nothing of one message may be left in another.
#[tokio::test(flavor = "multi_thread")]
async fn whatever_a_connection_publishes_comes_back_as_it_was() {
    let mut server = TestServerBuilder::new().spawn().await;
    let client = server.connect().await;
    let create = client.create_stream(b"mixed", b"k", 0, 0, 0, 1, 0, 0, 0, 60_000);
    let stream = TestServer::parse_id(&create.await.unwrap());

    let mut sent: Vec<(Bytes, &[u8])> = Vec::new();
    for (round, size) in [7, 100_000, 0, 300].into_iter().enumerate() {
        let body = |n: u8| Bytes::from(vec![round as u8 * 16 + n; size + usize::from(n)]);
        let id = |n: u8| format!("{round}-{n}").into_bytes();
        let (one, three) = (id(1), id(3));
        client.publish_wait_with_id(stream, b"k", &id(0), body(0)).await.unwrap();
        let batch = [
            BatchEntry::with_msg_id(b"k", &one, body(1)),
            BatchEntry::new(b"k", body(2)),
            BatchEntry::with_msg_id(b"k", &three, body(3)),
        ];
        client.publish_batch_wait(stream, &batch).await.unwrap();
        client.publish_with_reply_msg_id(stream, b"k", b"back", &id(4), body(4)).await.unwrap();
        client.publish_with_reply(stream, b"k", b"there", body(5)).await.unwrap();
        client.publish_wait(stream, b"k", body(6)).await.unwrap();
        sent.extend((0..4).map(|n| (body(n), &b""[..])));
        sent.extend([(body(4), &b"back"[..]), (body(5), b"there"), (body(6), b"")]);
    }

    let create = client.create_consumer(stream, b"c", b"c", b"", 0, 1, 0, 0, 5_000, 0);
    let consumer = TestServer::parse_id(&create.await.unwrap());
    let mut sub = client.subscribe(stream, consumer, b"").await.unwrap();
    let got = receive(&mut sub, sent.len()).await;
    assert_eq!(got.len(), sent.len());
    for (i, (got, (body, back))) in got.iter().zip(&sent).enumerate() {
        assert!(got.data() == &body[..] && got.reply_to_raw() == *back, "message {i}");
    }
    server.shutdown().await;
}

/// Cross-restart with a consumer: after reboot the idempotency state is
/// rebuilt from the journal, duplicate msg_ids are still rejected, new ones
/// succeed, and the consumer only receives the new message (no replay of
/// already-acked messages from the previous boot).
#[tokio::test(flavor = "multi_thread")]
async fn cross_restart_idempotency_with_consumer() {
    let dir = tempfile::tempdir().unwrap();
    let dir_str = dir.path().to_str().unwrap();

    // ── First boot: publish, consume, ack ────────────────────────────────
    {
        let mut server = TestServerBuilder::new().data_dir(dir_str).spawn().await;
        let client = server.connect().await;

        let resp = client
            .create_stream(
                b"restart_c",
                b"k.ev",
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
            .unwrap();
        let stream_id = TestServer::parse_id(&resp);

        let resp = client
            .create_consumer(
                stream_id, b"worker", b"worker", b"", 100u16, 1u8,     // AckPolicy::Explicit
                0u8,     // DeliverPolicy::All
                0u8,     // DeliverMode::default
                5000u32, // ack_wait_ms
                0u64,
            )
            .await
            .unwrap();
        let consumer_id = TestServer::parse_id(&resp);
        let mut handle = client.subscribe(stream_id, consumer_id, b"").await.unwrap();

        // Publish with msg_id "dedup-1".
        client
            .publish_wait_with_id(
                stream_id,
                b"k.ev",
                b"dedup-1",
                Bytes::from_static(b"first-payload"),
            )
            .await
            .expect("first publish");

        // Consume and ack.
        let msg = tokio::time::timeout(std::time::Duration::from_secs(3), handle.recv())
            .await
            .expect("delivery within 3s")
            .expect("subscription open");
        assert_eq!(msg.payload().as_ref(), b"first-payload");
        msg.ack();

        // Answered in order, so after this the broker has the ack.
        client.get_stream(b"restart_c").await.expect("round trip");
        server.shutdown().await;
    }

    // ── Second boot: same data_dir ───────────────────────────────────────
    {
        let mut server = TestServerBuilder::new().data_dir(dir_str).spawn().await;
        let client = server.connect().await;

        // Verify the stream survived restart.
        let resp = client.list_streams(0, 1000).await.unwrap();
        assert_eq!(
            TestServer::stream_count(&resp),
            1,
            "stream must survive restart"
        );
        let stream_id = TestServer::find_stream_id(&resp, b"restart_c")
            .expect("must find stream by name after restart");

        // Re-publishing "dedup-1" must be REJECTED — idempotency state rebuilt.
        let err = client
            .publish_wait_with_id(
                stream_id,
                b"k.ev",
                b"dedup-1",
                Bytes::from_static(b"replay-attempt"),
            )
            .await
            .expect_err("duplicate msg_id must be rejected after restart");
        assert!(
            is_duplicate(&err),
            "expected IdempotencyDuplicate after restart, got {err:?}"
        );

        // Publish a NEW msg_id "dedup-2" — must succeed.
        client
            .publish_wait_with_id(
                stream_id,
                b"k.ev",
                b"dedup-2",
                Bytes::from_static(b"second-payload"),
            )
            .await
            .expect("new msg_id must be accepted after restart");

        // Re-create consumer (same name returns same id) and subscribe.
        let resp = client
            .create_consumer(
                stream_id, b"worker", b"worker", b"", 100u16, 1u8,     // AckPolicy::Explicit
                0u8,     // DeliverPolicy::All
                0u8,     // DeliverMode::default
                5000u32, // ack_wait_ms
                0u64,
            )
            .await
            .unwrap();
        let consumer_id = TestServer::parse_id(&resp);
        let mut handle = client.subscribe(stream_id, consumer_id, b"").await.unwrap();

        // The first was acked and the duplicate refused. What comes has no
        // trace of the msg_id: the broker takes it off.
        let got = receive(&mut handle, 1).await;
        let got: Vec<Bytes> = got.iter().map(|m| m.payload()).collect();
        assert_eq!(got, [&b"second-payload"[..]]);

        server.shutdown().await;
    }
}

// ═══════════════════════════════════════════════════════════════════════════
// Client-side publish_with_headers — pre-encoded ExtendedPayload path
// ═══════════════════════════════════════════════════════════════════════════

/// The new `publish_with_headers` API pre-encodes the ExtendedPayload on the
/// client and sets `entry_flags = HAS_HEADERS`. The server must store it
/// as-is, and the drain must strip headers so consumers see only the user
/// payload.
#[tokio::test(flavor = "multi_thread")]
async fn publish_with_headers_roundtrip() {
    let mut server = TestServerBuilder::new().spawn().await;
    let client = server.connect().await;

    let resp = client
        .create_stream(b"hdrs", b"orders.created", 0, 0, 0, 1, 0, 0, 0, 60_000)
        .await
        .unwrap();
    let stream_id = TestServer::parse_id(&resp);

    let resp = client
        .create_consumer(
            stream_id, b"c_hdrs", b"c_hdrs", b"", 100u16, 1u8, 0u8, 0u8, 5000u32, 0u64,
        )
        .await
        .unwrap();
    let consumer_id = TestServer::parse_id(&resp);
    let mut handle = client.subscribe(stream_id, consumer_id, b"").await.unwrap();

    let headers: &[(&[u8], &[u8])] = &[(b"trace-id", b"abc-123"), (b"source", b"checkout-svc")];
    client
        .publish_with_headers(
            stream_id,
            b"orders.created",
            headers,
            Bytes::from_static(b"order-payload"),
        )
        .await
        .expect("publish_with_headers");

    let msg = tokio::time::timeout(std::time::Duration::from_secs(3), handle.recv())
        .await
        .expect("message should arrive within 3s")
        .expect("subscription open");

    assert_eq!(
        msg.payload().as_ref(),
        b"order-payload",
        "consumer must receive only the user payload, headers stripped"
    );
    msg.ack();
    server.shutdown().await;
}

/// I4 (audit #9) — BATCH publish with `entry_flags = HAS_HEADERS` (payloads
/// are pre-encoded ExtendedPayloads carrying `msg-id` headers). The broker
/// used to store batch entries with `flags: 0`, so:
///   (a) consumers received the raw TLV ExtendedPayload wrapper as payload
///       (the drain only unwraps when the stored HAS_HEADERS flag is set);
///   (b) the restart dedup rebuild (which scans for HAS_HEADERS entries)
///       missed the batch's msg-ids, so a duplicate landed after reboot.
/// The reference client only sets HAS_HEADERS on single publish, so the
/// batch frame is built raw in-test (what a foreign client would send).
#[tokio::test(flavor = "multi_thread")]
async fn batch_publish_with_headers_delivers_clean_payload_and_dedups_after_restart() {
    use arbitro_proto::v2::header::entry_flag;
    use arbitro_proto::v2::ingress::batch_pub_frame::{BatchPubFrame, BATCH_PUB_ENTRY_HEADER_SIZE};
    use arbitro_proto::v2::magic::ARBITRO_MAGIC_V2;
    use arbitro_proto::wire::msg_headers::{encode_extended_payload_vec, HDR_MSG_ID};
    use tokio::io::AsyncWriteExt;

    let dir = tempfile::tempdir().unwrap();
    let dir_str = dir.path().to_str().unwrap();

    // ── First boot: raw batch-with-headers publish, clean delivery ──────
    {
        let mut server = TestServerBuilder::new().data_dir(dir_str).spawn().await;
        let client = server.connect().await;

        let stream_id = TestServer::parse_id(
            &client
                .create_stream(b"batch_hdrs", b"k.>", 0, 0, 0, 1, 0, 0, 0, 60_000)
                .await
                .unwrap(),
        );
        let consumer_id = TestServer::parse_id(
            &client
                .create_consumer(
                    stream_id, b"bh_c", b"bh_c", b"", 100u16, 1u8, 0u8, 0u8, 5000u32, 0u64,
                )
                .await
                .unwrap(),
        );
        let mut handle = client.subscribe(stream_id, consumer_id, b"").await.unwrap();

        // Build two pre-encoded ExtendedPayloads with msg-id headers —
        // ids live in the TLV block, NOT the per-entry msg_id field.
        let ext1 =
            encode_extended_payload_vec(b"clean-payload-1", &[(HDR_MSG_ID, b"batch-hdr-id-1")]);
        let ext2 =
            encode_extended_payload_vec(b"clean-payload-2", &[(HDR_MSG_ID, b"batch-hdr-id-2")]);
        let entries: [(&[u8], &[u8], &[u8]); 2] = [(b"k.a", b"", &ext1), (b"k.b", b"", &ext2)];
        let mut tail_bytes = 0usize;
        for (s, m, p) in &entries {
            tail_bytes += BATCH_PUB_ENTRY_HEADER_SIZE + s.len() + m.len() + p.len();
        }
        let mut frame = vec![0u8; BatchPubFrame::wire_size(tail_bytes)];
        BatchPubFrame::encode_into(
            &mut frame,
            1,
            stream_id,
            0,
            entry_flag::HAS_HEADERS,
            &entries,
        );

        // Raw socket — HELLO + the batch frame (foreign-client path).
        let mut sock = tokio::net::TcpStream::connect(&server.addr)
            .await
            .expect("raw connect");
        let mut hello = Vec::with_capacity(8);
        hello.extend_from_slice(&ARBITRO_MAGIC_V2.to_le_bytes());
        hello.extend_from_slice(&[0u8; 4]);
        sock.write_all(&hello).await.expect("write HELLO");
        sock.write_all(&frame).await.expect("write batch frame");
        sock.flush().await.expect("flush");

        // Delivery is the sync point. Payloads must be the CLEAN user
        // payloads — no TLV wrapper (pre-fix: raw ExtendedPayload bytes).
        let mut got = Vec::new();
        for _ in 0..2 {
            let msg = tokio::time::timeout(std::time::Duration::from_secs(3), handle.recv())
                .await
                .expect("batch message should arrive within 3s")
                .expect("subscription open");
            got.push(msg.payload().to_vec());
            msg.ack();
        }
        got.sort();
        assert_eq!(
            got,
            vec![b"clean-payload-1".to_vec(), b"clean-payload-2".to_vec()],
            "consumer must receive only the user payloads — HAS_HEADERS \
             metadata must be stripped (stored flags must carry HAS_HEADERS)"
        );

        // In-session dedup of the header-carried ids already worked
        // pre-fix; sanity-check it still does.
        let err = client
            .publish_wait_with_id(
                stream_id,
                b"k.a",
                b"batch-hdr-id-1",
                Bytes::from_static(b"same-session-dup"),
            )
            .await
            .expect_err("same-session duplicate of a batch header id");
        assert!(is_duplicate(&err));

        drop(sock);
        server.shutdown().await;
    }

    // ── Second boot: dedup rebuild must find the batch msg-ids ─────────
    {
        let mut server = TestServerBuilder::new().data_dir(dir_str).spawn().await;
        let client = server.connect().await;

        let resp = client.list_streams(0, 1000).await.unwrap();
        let stream_id =
            TestServer::find_stream_id(&resp, b"batch_hdrs").expect("stream must survive restart");

        // Pre-fix the rebuild skipped flags:0 entries → this landed.
        let err = client
            .publish_wait_with_id(
                stream_id,
                b"k.a",
                b"batch-hdr-id-2",
                Bytes::from_static(b"post-restart-dup"),
            )
            .await
            .expect_err("batch msg-id must survive restart in the dedup window");
        assert!(
            is_duplicate(&err),
            "expected IdempotencyDuplicate after restart, got {err:?}"
        );

        // A fresh id must still be accepted.
        client
            .publish_wait_with_id(
                stream_id,
                b"k.a",
                b"fresh-after-restart",
                Bytes::from_static(b"v"),
            )
            .await
            .expect("fresh id accepted after restart");

        server.shutdown().await;
    }
}

/// publish_with_headers with a `msg-id` header entry enables idempotency
/// dedup. A second publish with the same msg-id must be rejected.
#[tokio::test(flavor = "multi_thread")]
async fn publish_with_headers_dedup() {
    let mut server = TestServerBuilder::new().spawn().await;
    let client = server.connect().await;

    let resp = client
        .create_stream(b"hdrs_dedup", b"orders.new", 0, 0, 0, 1, 0, 0, 0, 60_000)
        .await
        .unwrap();
    let stream_id = TestServer::parse_id(&resp);

    let headers: &[(&[u8], &[u8])] = &[(b"msg-id", b"unique-order-42"), (b"priority", b"high")];

    client
        .publish_with_headers(
            stream_id,
            b"orders.new",
            headers,
            Bytes::from_static(b"first"),
        )
        .await
        .expect("first publish");

    let err = client
        .publish_with_headers(
            stream_id,
            b"orders.new",
            headers,
            Bytes::from_static(b"duplicate"),
        )
        .await
        .expect_err("duplicate must fail");

    assert!(
        is_duplicate(&err),
        "expected IdempotencyDuplicate, got: {err:?}"
    );
    server.shutdown().await;
}

// ═══════════════════════════════════════════════════════════════════════════
// Refused publishes
// ═══════════════════════════════════════════════════════════════════════════

/// A stream that holds `max_msgs` and refuses the next (DiscardPolicy::New).
async fn refusing_stream(client: &Client, name: &[u8], max_msgs: u64) -> u32 {
    let resp = client
        .create_stream(name, b"k.a", max_msgs, 0, 0, 1, 0, 0, 1, 60_000)
        .await
        .unwrap();
    TestServer::parse_id(&resp)
}

fn is_full(err: &ClientError) -> bool {
    matches!(
        err,
        ClientError::Broker {
            code: ErrorCode::StreamFull
        }
    )
}

/// The broker answers "duplicate" to an id it has seen, and a client takes
/// that for a success. So an id whose message was refused must stay unused:
/// otherwise the retry is the loss.
#[tokio::test(flavor = "multi_thread")]
async fn a_refused_publish_does_not_use_up_its_msg_id() {
    let mut server = TestServerBuilder::new().spawn().await;
    let client = server.connect().await;
    let id = refusing_stream(&client, b"refuse", 1).await;
    let body = Bytes::from_static(b"v");
    client
        .publish_wait(id, b"k.a", body.clone())
        .await
        .expect("fills the stream");

    let send = || client.publish_wait_with_id(id, b"k.a", b"once", body.clone());
    assert!(is_full(&send().await.unwrap_err()));
    client.purge_stream(b"refuse").await.unwrap();
    let retry = send().await;
    assert!(retry.is_ok(), "the retry was refused: {retry:?}");
    server.shutdown().await;
}

/// A publish that asks for a reply is a publish: same quota, same dedup.
#[tokio::test(flavor = "multi_thread")]
async fn a_publish_with_reply_obeys_the_quota_and_keeps_its_id_after_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let dir_str = dir.path().to_str().unwrap();
    let body = Bytes::from_static(b"v");

    let mut server = TestServerBuilder::new().data_dir(dir_str).spawn().await;
    let client = server.connect().await;
    let id = refusing_stream(&client, b"replies", 1).await;
    let send = |client: &Client, msg_id: &'static [u8]| {
        client.publish_with_reply_msg_id(id, b"k.a", b"back", msg_id, body.clone())
    };
    send(&client, b"first").await.unwrap();
    let over = send(&client, b"second").await;
    assert!(over.as_ref().is_err_and(is_full), "over quota: {over:?}");
    server.shutdown().await;

    let mut server = TestServerBuilder::new().data_dir(dir_str).spawn().await;
    let client = server.connect().await;
    let again = send(&client, b"first").await;
    assert!(again.as_ref().is_err_and(is_duplicate), "{again:?}");
    server.shutdown().await;
}

/// Ids belong to a stream, also when a restart reads them back from the
/// journal it shares: not to its neighbour, and not to the next stream that
/// gets the name and the internal id of a deleted one.
#[tokio::test(flavor = "multi_thread")]
async fn a_restart_gives_back_each_stream_only_its_own_ids() {
    let dir = tempfile::tempdir().unwrap();
    let dir_str = dir.path().to_str().unwrap();
    let boot = || TestServerBuilder::new().data_dir(dir_str).shard_count(1).spawn();
    let body = Bytes::from_static(b"v");

    let mut server = boot().await;
    let client = server.connect().await;
    let create = |name: &'static [u8]| client.create_stream(name, name, 0, 0, 0, 1, 0, 0, 0, 60_000);
    let kept = TestServer::parse_id(&create(b"kept").await.unwrap());
    let reborn = TestServer::parse_id(&create(b"reborn").await.unwrap());
    client.publish_wait_with_id(kept, b"kept", b"one", body.clone()).await.unwrap();
    client.publish_wait_with_id(reborn, b"reborn", b"two", body.clone()).await.unwrap();
    client.delete_stream(b"reborn").await.unwrap();
    create(b"reborn").await.unwrap();
    server.shutdown().await;

    let mut server = boot().await;
    let client = server.connect().await;
    let own = client.publish_wait_with_id(kept, b"kept", b"one", body.clone()).await;
    assert!(own.as_ref().is_err_and(is_duplicate), "its own id: {own:?}");
    for id in [b"one", b"two"] {
        let sent = client.publish_wait_with_id(reborn, b"reborn", id, body.clone()).await;
        assert!(sent.is_ok(), "an id it never saw: {sent:?}");
    }
    server.shutdown().await;
}

/// The check and the append are one step: publishers racing for the last
/// places cannot all see them free.
#[tokio::test(flavor = "multi_thread")]
async fn racing_publishers_do_not_overshoot_the_quota() {
    const QUOTA: u64 = 50;
    let mut server = TestServerBuilder::new().spawn().await;
    let admin = server.connect().await;
    for round in 0..20 {
        let name = format!("quota-{round}");
        let id = refusing_stream(&admin, name.as_bytes(), QUOTA).await;
        let mut racers = tokio::task::JoinSet::new();
        for _ in 0..8 {
            let client = server.connect().await;
            racers.spawn(async move {
                let sends = (0..20)
                    .map(|_| client.publish_wait(id, b"k.a", Bytes::from_static(b"v")))
                    .collect::<Vec<_>>();
                let mut stored = 0;
                for send in sends {
                    match send.await {
                        Ok(_) => stored += 1,
                        Err(e) => assert!(is_full(&e), "round {round}: {e:?}"),
                    }
                }
                stored
            });
        }
        let stored: u64 = racers.join_all().await.into_iter().sum();
        assert_eq!(stored, QUOTA, "round {round}");
        admin.delete_stream(name.as_bytes()).await.unwrap();
    }
    server.shutdown().await;
}
