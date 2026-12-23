//! Regression tests for the security audit of `db2ae7e`.
//!
//! Each test states the behaviour the broker MUST have and names the finding
//! it covers. They were written red, against the code the audit read.

mod test_helper;
use test_helper::{TestServer, TestServerBuilder};

use std::time::Duration;

use arbitro_client_tokio::Client;

const ACK_EXPLICIT: u8 = 1;
const DELIVER_ALL: u8 = 0;
const MODE_FANOUT: u8 = 0;
const MODE_QUEUE: u8 = 1;
/// Per-connection consumer quota (`Config::max_consumers_per_conn` default).
const CONSUMERS_PER_CONN: usize = 1000;

async fn stream(client: &Client, name: &[u8]) -> u32 {
    let mut filter = name.to_vec();
    filter.extend_from_slice(b".>");
    let resp = client
        .create_stream(name, &filter, 0, 0, 0, 1, 0, 0, 0, 0)
        .await
        .expect("create stream");
    TestServer::parse_id(&resp)
}

async fn try_consumer(
    client: &Client,
    stream_id: u32,
    name: &[u8],
    group: &[u8],
    filter: &[u8],
    mode: u8,
) -> Option<u32> {
    client
        .create_consumer(stream_id, name, group, filter, 0, ACK_EXPLICIT, DELIVER_ALL, mode, 30_000, 0)
        .await
        .ok()
        .map(|resp| TestServer::parse_id(&resp))
}

/// A raw protocol connection past the HELLO, for a peer the client library
/// would not be: one that keeps writing after Disconnect, or drops its
/// socket without one.
async fn raw_connection(addr: &str) -> tokio::net::TcpStream {
    use arbitro_proto::v2::ingress::hello::{HelloFrame, Role};
    use tokio::io::AsyncWriteExt;
    use zerocopy::IntoBytes;
    let mut sock = tokio::net::TcpStream::connect(addr).await.expect("connect");
    sock.write_all(HelloFrame::new(Role::Client).as_bytes()).await.expect("HELLO");
    sock
}

/// AUDIT P1-4. Disconnect (like eviction) dropped the session but left the
/// read loop running: the socket kept dispatching frames, uncounted by
/// `max_connections`.
#[tokio::test(flavor = "multi_thread")]
async fn a_connection_that_sent_disconnect_cannot_publish() {
    use arbitro_proto::action::Action;
    use arbitro_proto::v2::header::Header;
    use arbitro_proto::v2::ingress::pub_frame::PubFrame;
    use tokio::io::AsyncWriteExt;
    use zerocopy::IntoBytes;

    let mut server = TestServerBuilder::new().spawn().await;
    let client = server.connect().await;
    let sid = stream(&client, b"dc").await;

    let mut raw = raw_connection(&server.addr).await;
    raw.write_all(Header::new(Action::Disconnect.as_u16(), 8, 1).as_bytes()).await.unwrap();
    raw.write_all(&[0u8; 8]).await.unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    let mut publish = vec![0u8; PubFrame::wire_size(4, 0, 4)];
    PubFrame::encode_into(&mut publish, 2, sid, 0, 0, b"dc.a", b"", b"late");
    let _ = raw.write_all(&publish).await;
    tokio::time::sleep(Duration::from_millis(300)).await;

    let cid = try_consumer(&client, sid, b"reader", b"reader", b"", MODE_FANOUT)
        .await
        .expect("consumer");
    let mut sub = client.subscribe(sid, cid, b"").await.expect("subscribe");
    let got = tokio::time::timeout(Duration::from_secs(1), sub.recv()).await;
    assert!(got.is_err(), "a publish sent after Disconnect was stored");
    server.shutdown().await;
}

/// AUDIT N-7. A socket closed without a Disconnect frame skipped the cron and
/// subscription cleanup: the dead connection stayed a cron worker, took the
/// next fire, and with no timeout the cron never fired again.
#[tokio::test(flavor = "multi_thread")]
async fn a_dropped_connection_leaves_no_cron_worker_behind() {
    use arbitro_proto::wire::cron::{encode_create_cron, CreateCronBody};
    use std::sync::atomic::{AtomicU64, Ordering};
    use tokio::io::AsyncWriteExt;

    let mut server = TestServerBuilder::new().spawn().await;
    let every_second = CreateCronBody {
        name: "tick".into(),
        every: "* * * * * *".into(),
        tz: None,
        timeout_ms: 0,
        overlap: false,
    };
    let mut raw = raw_connection(&server.addr).await;
    raw.write_all(&encode_create_cron(1, &every_second)).await.unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    drop(raw);
    tokio::time::sleep(Duration::from_millis(300)).await;

    let client = server.connect().await;
    let fires = std::sync::Arc::new(AtomicU64::new(0));
    let counted = fires.clone();
    let cron = client
        .cron(b"tick")
        .every(b"* * * * * *")
        .run(move |_ctx| {
            let counted = counted.clone();
            async move {
                counted.fetch_add(1, Ordering::Relaxed);
            }
        })
        .await
        .expect("join cron");
    tokio::time::sleep(Duration::from_secs(4)).await;
    let n = fires.load(Ordering::Relaxed);
    assert!(n >= 2, "the live worker got {n} fires in 4 s: the dropped connection kept its slot");
    cron.stop().await.unwrap();
    server.shutdown().await;
}

/// The action of the next frame the broker sends on a raw connection.
async fn reply_action(sock: &mut tokio::net::TcpStream) -> u16 {
    use tokio::io::AsyncReadExt;
    let mut header = [0u8; arbitro_proto::v2::header::HEADER_SIZE];
    tokio::time::timeout(Duration::from_secs(5), sock.read_exact(&mut header))
        .await
        .expect("reply within 5 s")
        .expect("read reply");
    let len = u32::from_le_bytes(header[4..8].try_into().unwrap()) as usize;
    let mut body = vec![0u8; len];
    sock.read_exact(&mut body).await.expect("reply body");
    u16::from_le_bytes([header[0], header[1]])
}

/// Sends one Subscribe with `filters` on a raw connection; returns the reply action.
async fn raw_subscribe(server: &TestServer, consumer_id: u32, filters: Vec<Vec<u8>>) -> u16 {
    use arbitro_proto::v2::cold::{ColdBody, Subscribe};
    use tokio::io::AsyncWriteExt;
    let mut raw = raw_connection(&server.addr).await;
    let frame = Subscribe { consumer_id, subscription_id: 1, filters }.encode(1);
    raw.write_all(&frame).await.expect("write subscribe");
    reply_action(&mut raw).await
}

/// AUDIT P1-7 / P2-3. `subject_limits` had no count, length or syntax check;
/// past u16::MAX the metadata encoder silently truncated the count, so the
/// consumer came back after a restart with different limits.
#[tokio::test(flavor = "multi_thread")]
async fn subject_limits_are_bounded_and_validated() {
    use arbitro_proto::v2::manager::SubjectLimit;
    let mut server = TestServerBuilder::new().spawn().await;
    let client = server.connect().await;
    let sid = stream(&client, b"sl").await;
    let patterns: Vec<Vec<u8>> = (0..2000).map(|i| format!("sl.k{i}").into_bytes()).collect();
    let many: Vec<SubjectLimit<'_>> = patterns.iter().map(|p| SubjectLimit { pattern: p, limit: 1 }).collect();
    let create = |name: &'static [u8], limits: Vec<SubjectLimit<'static>>| {
        let client = client.clone();
        async move {
            client
                .create_consumer_with_limits(sid, name, name, b"", 0, ACK_EXPLICIT, DELIVER_ALL, MODE_FANOUT, 30_000, 0, &limits)
                .await
        }
    };
    let too_many = client
        .create_consumer_with_limits(sid, b"many", b"many", b"", 0, ACK_EXPLICIT, DELIVER_ALL, MODE_FANOUT, 30_000, 0, &many)
        .await;
    assert!(too_many.is_err(), "2000 subject limits were accepted");
    let malformed = create(b"bad", vec![SubjectLimit { pattern: b"sl..x", limit: 1 }]).await;
    assert!(malformed.is_err(), "a malformed subject-limit pattern was accepted");
    let fine = create(b"ok", vec![SubjectLimit { pattern: b"sl.>", limit: 1 }]).await;
    assert!(fine.is_ok(), "control: one valid limit must be accepted");
    server.shutdown().await;
}

/// AUDIT N-14. A subscription's filter list had no length cap, and a
/// management frame's JSON body was bounded only by the 64 MiB frame limit.
#[tokio::test(flavor = "multi_thread")]
async fn a_subscription_cannot_carry_unbounded_filters() {
    use arbitro_proto::action::Action;
    let mut server = TestServerBuilder::new().spawn().await;
    let client = server.connect().await;
    let sid = stream(&client, b"fl").await;
    let cid = try_consumer(&client, sid, b"c", b"c", b"", MODE_FANOUT).await.expect("consumer");

    let many = raw_subscribe(&server, cid, vec![b"fl.a".to_vec(); 1000]).await;
    assert_eq!(many, Action::RepError.as_u16(), "1000 filters on one subscription were accepted");
    let huge = raw_subscribe(&server, cid, vec![Vec::new(); 1_000_000]).await;
    assert_eq!(huge, Action::RepError.as_u16(), "a multi-megabyte management body was decoded");
    let one = raw_subscribe(&server, cid, vec![b"fl.a".to_vec()]).await;
    assert_eq!(one, Action::RepOk.as_u16(), "control: one filter must be accepted");
    server.shutdown().await;
}

/// AUDIT N-14. A cron name past u16::MAX bytes was encoded with a truncated
/// length; nothing bounded it at all.
#[tokio::test(flavor = "multi_thread")]
async fn a_cron_name_is_bounded() {
    let mut server = TestServerBuilder::new().spawn().await;
    let client = server.connect().await;
    let name = vec![b'c'; 300];
    let created = client.cron(&name).every(b"* * * * * *").run(|_ctx| async {}).await;
    assert!(created.is_err(), "a 300-byte cron name was accepted");
    server.shutdown().await;
}

/// AUDIT N-14. A PublishBatch frame's entry count was bounded only by the
/// frame size: millions of one-byte entries each allocated a full entry.
/// Raw, because the client library splits large batches itself.
#[tokio::test(flavor = "multi_thread")]
async fn a_publish_batch_has_an_entry_cap() {
    use arbitro_proto::action::Action;
    use arbitro_proto::v2::ingress::batch_pub_frame::BatchPubFrame;
    use arbitro_proto::v2::ingress::BATCH_PUB_ENTRY_HEADER_SIZE;
    use tokio::io::AsyncWriteExt;
    const ENTRIES: usize = 70_000;
    let mut server = TestServerBuilder::new().spawn().await;
    let client = server.connect().await;
    let sid = stream(&client, b"pb").await;
    let entries: Vec<(&[u8], &[u8], &[u8])> = (0..ENTRIES).map(|_| (&b"pb.a"[..], &b""[..], &b"x"[..])).collect();
    let tail = ENTRIES * (BATCH_PUB_ENTRY_HEADER_SIZE + 4 + 1);
    let mut frame = vec![0u8; BatchPubFrame::wire_size(tail)];
    BatchPubFrame::encode_into(&mut frame, 1, sid, 0, 0, &entries);

    let mut raw = raw_connection(&server.addr).await;
    raw.write_all(&frame).await.expect("write batch");
    assert_eq!(
        reply_action(&mut raw).await,
        Action::RepError.as_u16(),
        "a {ENTRIES}-entry batch frame was accepted"
    );
    server.shutdown().await;
}

/// Found testing N-15: `Config::max_*_per_conn` never reached the connection
/// registry, which kept its built-in 1000 whatever the operator configured.
#[tokio::test(flavor = "multi_thread")]
async fn the_configured_consumer_quota_is_honoured() {
    let mut server = TestServerBuilder::new().max_consumers_per_conn(2).spawn().await;
    let client = server.connect().await;
    let sid = stream(&client, b"cq").await;
    assert!(try_consumer(&client, sid, b"a", b"a", b"", MODE_FANOUT).await.is_some());
    assert!(try_consumer(&client, sid, b"b", b"b", b"", MODE_FANOUT).await.is_some());
    let third = try_consumer(&client, sid, b"c", b"c", b"", MODE_FANOUT).await;
    assert_eq!(third, None, "a quota of 2 consumers per connection let a third through");
    server.shutdown().await;
}

/// AUDIT N-15. Nothing bounded how many subscriptions one connection could
/// open, and each one rebuilds the shard's snapshot.
#[tokio::test(flavor = "multi_thread")]
async fn subscriptions_per_connection_are_capped() {
    let mut server = TestServerBuilder::new().max_subscriptions_per_conn(100).spawn().await;
    let client = server.connect().await;
    let sid = stream(&client, b"sc").await;
    let cid = try_consumer(&client, sid, b"c", b"c", b"", MODE_FANOUT).await.expect("consumer");
    let opened = client
        .subscribe_batch(sid, cid, vec![b"sc.a".to_vec(); 100])
        .await
        .expect("100 subscriptions within the cap");
    assert!(opened.rejected.is_empty(), "control: the first 100 are accepted");
    let past = client.subscribe(sid, cid, b"sc.b").await;
    assert!(past.is_err(), "subscription #101 was accepted past a cap of 100");
    server.shutdown().await;
}

/// AUDIT P1-1b. Unsubscribe carried only the consumer id, so dropping one
/// filtered subscription retired its siblings on the same connection too.
#[tokio::test(flavor = "multi_thread")]
async fn dropping_one_subscription_leaves_its_siblings_on_the_connection() {
    let mut server = TestServerBuilder::new().spawn().await;
    let client = server.connect().await;
    let sid = stream(&client, b"ub").await;
    let cid = try_consumer(&client, sid, b"c", b"c", b"", MODE_FANOUT).await.expect("consumer");
    let handle_a = client.subscribe(sid, cid, b"ub.a").await.expect("subscribe a");
    let mut handle_b = client.subscribe(sid, cid, b"ub.b").await.expect("subscribe b");

    drop(handle_a);
    // Frames on one connection are handled in order: this lands after the Unsubscribe.
    client.get_stream(b"ub").await.expect("round trip");

    client
        .publish_wait(sid, b"ub.b", bytes::Bytes::from_static(b"still here"))
        .await
        .expect("publish");
    let got = tokio::time::timeout(Duration::from_secs(3), handle_b.recv()).await;
    assert!(matches!(got, Ok(Some(_))), "dropping subscription ub.a retired sibling ub.b");
    server.shutdown().await;
}

/// A stream with a five-minute dedup window.
async fn idempotent_stream(client: &Client, name: &[u8]) -> u32 {
    let mut filter = name.to_vec();
    filter.extend_from_slice(b".>");
    let resp = client
        .create_stream(name, &filter, 0, 0, 0, 1, 0, 0, 0, 300_000)
        .await
        .expect("create stream");
    TestServer::parse_id(&resp)
}

/// AUDIT P1-5. Every distinct msg_id was kept for the window with no length
/// cap (ids up to 64 KiB).
#[tokio::test(flavor = "multi_thread")]
async fn a_dedup_msg_id_has_a_length_cap() {
    let mut server = TestServerBuilder::new().spawn().await;
    let client = server.connect().await;
    let sid = idempotent_stream(&client, b"il").await;
    let long_id = vec![b'i'; 1000];
    let sent = client
        .publish_wait_with_id(sid, b"il.a", &long_id, bytes::Bytes::from_static(b"p"))
        .await;
    assert!(sent.is_err(), "a 1000-byte msg_id was tracked for the dedup window");
    let ok = client
        .publish_wait_with_id(sid, b"il.a", b"short-id", bytes::Bytes::from_static(b"p"))
        .await;
    assert!(ok.is_ok(), "control: a short id is accepted");
    server.shutdown().await;
}

/// AUDIT P1-5. The dedup tracker had no byte cap: distinct ids inside the
/// window grew it without bound. Past its budget a publish must be refused
/// explicitly, never let through undeduplicated.
#[tokio::test(flavor = "multi_thread")]
async fn the_dedup_tracker_has_a_memory_budget() {
    use arbitro_client_tokio::BatchEntry;
    let mut server = TestServerBuilder::new().spawn().await;
    let client = server.connect().await;
    let sid = idempotent_stream(&client, b"ib").await;
    let payload = bytes::Bytes::from_static(b"p");
    let mut refused = false;
    for batch in 0..1200u32 {
        let ids: Vec<Vec<u8>> = (0..256u32)
            .map(|i| format!("{batch:08}-{i:04}-{}", "x".repeat(230)).into_bytes())
            .collect();
        let entries: Vec<BatchEntry<'_>> = ids
            .iter()
            .map(|id| BatchEntry { subject: b"ib.a", msg_id: id, payload: payload.clone() })
            .collect();
        if client.publish_batch_wait(sid, &entries).await.is_err() {
            refused = true;
            break;
        }
    }
    assert!(refused, "307 200 distinct 245-byte ids (~75 MB) were all kept for the window");
    server.shutdown().await;
}

/// AUDIT N-10. A `discard = New` quota was checked against the whole shard's
/// totals: a neighbour stream filled a victim's quota, and a purged stream
/// stayed "full" because tombstones still counted.
#[tokio::test(flavor = "multi_thread")]
async fn a_stream_quota_counts_only_that_streams_live_messages() {
    const DISCARD_NEW: u8 = 1;
    let mut server = TestServerBuilder::new().shard_count(1).spawn().await;
    let client = server.connect().await;
    let capped = TestServer::parse_id(
        &client
            .create_stream(b"qa", b"qa.>", 10, 0, 0, 1, 0, 0, DISCARD_NEW, 0)
            .await
            .expect("create capped stream"),
    );
    let neighbour = stream(&client, b"qb").await;
    let one = || bytes::Bytes::from_static(b"m");

    for _ in 0..20 {
        client.publish_wait(neighbour, b"qb.a", one()).await.expect("neighbour publish");
    }
    for i in 0..10 {
        let sent = client.publish_wait(capped, b"qa.a", one()).await;
        assert!(sent.is_ok(), "publish #{i} to an empty capped stream was refused: the neighbour's messages counted");
    }
    let eleventh = client.publish_wait(capped, b"qa.a", one()).await;
    assert!(eleventh.is_err(), "control: the 11th message past max_msgs=10 is refused");

    client.purge_stream(b"qa").await.expect("purge");
    let after_purge = client.publish_wait(capped, b"qa.a", one()).await;
    assert!(after_purge.is_ok(), "a purged stream stayed full: purged entries still counted");
    server.shutdown().await;
}

/// AUDIT N-18. `now_ms + delay_ms` on a wire u64 wrapped: a near-u64::MAX
/// delay became a deadline in the past, passed the 7-day check, and matured
/// at once.
#[tokio::test(flavor = "multi_thread")]
async fn a_delay_that_overflows_the_clock_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let mut server = TestServerBuilder::new().data_dir(dir.path().to_str().unwrap()).spawn().await;
    let client = server.connect().await;
    let sid = stream(&client, b"dl").await;
    let sent = client
        .publish_delayed(sid, b"dl.a", bytes::Bytes::from_static(b"p"), u64::MAX - 1_000)
        .await;
    assert!(sent.is_err(), "a delay of ~u64::MAX ms was accepted");
    server.shutdown().await;
}

/// AUDIT N-11. With a certificate configured, a broker built without the
/// `tls` feature (the default build) listened in plaintext; only a banner
/// line said so. An operator who asked for TLS must not get cleartext.
#[cfg(not(feature = "tls"))]
#[tokio::test(flavor = "multi_thread")]
async fn a_tls_config_on_a_build_without_tls_refuses_to_start() {
    let mut config = arbitro_server::Config::default().listen_addr("127.0.0.1:0");
    config.tls_cert = Some("cert.pem".into());
    config.tls_key = Some("key.pem".into());
    let started = tokio::time::timeout(Duration::from_secs(2), arbitro_server::ArbitroServer::new(config).run()).await;
    assert!(
        matches!(started, Ok(Err(_))),
        "the broker was asked for TLS and served plaintext instead of refusing"
    );
}

/// The status line of one HTTP GET, sent with `extra` header lines.
async fn http_status(addr: &str, path: &str, extra: &str) -> String {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    for _ in 0..100 {
        if let Ok(mut sock) = tokio::net::TcpStream::connect(addr).await {
            let req = format!("GET {path} HTTP/1.1\r\nHost: x\r\n{extra}\r\n");
            sock.write_all(req.as_bytes()).await.expect("request");
            let mut resp = Vec::new();
            let _ = tokio::time::timeout(Duration::from_secs(5), sock.read_to_end(&mut resp)).await;
            return String::from_utf8_lossy(&resp).lines().next().unwrap_or_default().to_string();
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("http endpoint at {addr} never came up");
}

/// AUDIT P2-5. `/metrics` answered anyone, even on a broker that requires
/// authentication for every client connection.
#[tokio::test(flavor = "multi_thread")]
async fn metrics_require_the_brokers_credentials() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let broker = listener.local_addr().expect("local addr").to_string();
    // The server opens the metrics port itself, so this one is picked and let go.
    let metrics = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().to_string();
    let mut config = arbitro_server::Config::default().listen_addr(broker);
    config.auth_token = Some("s3cret".into());
    config.metrics_listen = Some(metrics.clone());
    let mut server = arbitro_server::ArbitroServer::new(config);
    server.set_listener(listener);
    let running = tokio::spawn(server.run());

    let anonymous = http_status(&metrics, "/metrics", "").await;
    assert!(anonymous.contains("401"), "/metrics answered without credentials: {anonymous}");
    let wrong = http_status(&metrics, "/metrics", "Authorization: Bearer nope\r\n").await;
    assert!(wrong.contains("401"), "/metrics accepted a wrong token: {wrong}");
    let ok = http_status(&metrics, "/metrics", "Authorization: Bearer s3cret\r\n").await;
    assert!(ok.contains("200"), "control: the broker's token is accepted: {ok}");
    running.abort();
}

/// AUDIT N-4. DeleteMessage tombstoned a bare shard-global seq: the stream it
/// named only picked the shard, so it deleted another stream's message.
#[tokio::test(flavor = "multi_thread")]
async fn delete_message_only_deletes_inside_the_named_stream() {
    let mut server = TestServerBuilder::new().shard_count(1).spawn().await;
    let client = server.connect().await;
    let _x = stream(&client, b"dx").await;
    let y = stream(&client, b"dy").await;
    let reply = client
        .publish_wait(y, b"dy.a", bytes::Bytes::from_static(b"keep"))
        .await
        .expect("publish");
    let seq = u64::from_le_bytes(reply[..8].try_into().unwrap());

    let _ = client.delete_message(b"dx", seq).await;

    let cid = try_consumer(&client, y, b"reader", b"reader", b"", MODE_FANOUT)
        .await
        .expect("consumer");
    let mut sub = client.subscribe(y, cid, b"").await.expect("subscribe");
    let got = tokio::time::timeout(Duration::from_secs(3), sub.recv()).await;
    assert!(
        matches!(got, Ok(Some(_))),
        "a DeleteMessage naming stream dx deleted seq {seq} of stream dy"
    );
    server.shutdown().await;
}

/// AUDIT N-1. Once the consumer slots run out, the registry hands back a
/// `u32::MAX` sentinel; the filter write used it as an index before the
/// sentinel check, growing a Vec to 2^32 entries and aborting the process.
#[tokio::test(flavor = "multi_thread")]
async fn an_exhausted_consumer_pool_refuses_instead_of_crashing() {
    let mut server = TestServerBuilder::new().spawn().await;
    let admin = server.connect().await;
    let sid = stream(&admin, b"pool").await;

    let mut filled = 0usize;
    'fill: for c in 0..6 {
        let client = server.connect().await;
        for i in 0..CONSUMERS_PER_CONN {
            let name = format!("c{c}_{i}");
            if try_consumer(&client, sid, name.as_bytes(), b"g", b"", MODE_FANOUT).await.is_none() {
                break 'fill;
            }
            filled += 1;
        }
    }
    assert!(filled < 6 * CONSUMERS_PER_CONN, "precondition: the pool ran out");

    let late = server.connect().await;
    let refused = try_consumer(&late, sid, b"one_too_many", b"g", b"", MODE_FANOUT).await;
    assert_eq!(refused, None, "a create past the pool must be refused");
    let alive = tokio::time::timeout(Duration::from_secs(5), admin.get_stream(b"pool")).await;
    assert!(matches!(alive, Ok(Ok(_))), "the broker must still answer after the refusal");
    server.shutdown().await;
}

/// AUDIT N-12. A re-create with a different filter is rejected, but the
/// registry had already stored the new filter: the live consumer's
/// subscriptions were then checked against a filter it never had.
#[tokio::test(flavor = "multi_thread")]
async fn a_rejected_recreate_keeps_the_original_filter() {
    let mut server = TestServerBuilder::new().spawn().await;
    let client = server.connect().await;
    let sid = stream(&client, b"rf").await;

    let cid = try_consumer(&client, sid, b"c", b"c", b"rf.a.>", MODE_FANOUT)
        .await
        .expect("create");
    let again = try_consumer(&client, sid, b"c", b"c", b"rf.b.>", MODE_FANOUT).await;
    assert_eq!(again, None, "precondition: a different filter is a config mismatch");

    let sub = client.subscribe(sid, cid, b"rf.a.x").await;
    assert!(sub.is_ok(), "a subscription inside the original filter was refused");
    server.shutdown().await;
}

/// AUDIT N-2. A create refused by the subject rules kept the quota unit it
/// reserved: a connection's refused creates used up its own quota.
#[tokio::test(flavor = "multi_thread")]
async fn refused_creates_do_not_spend_the_connection_quota() {
    let mut server = TestServerBuilder::new().spawn().await;
    let client = server.connect().await;
    let sid = stream(&client, b"rq").await;

    for i in 0..=CONSUMERS_PER_CONN {
        let name = format!("bad{i}");
        let refused = try_consumer(&client, sid, name.as_bytes(), b"g", b"elsewhere.>", MODE_FANOUT).await;
        assert_eq!(refused, None, "precondition: a filter outside the stream is refused");
    }
    let ok = try_consumer(&client, sid, b"good", b"g", b"", MODE_FANOUT).await;
    assert!(ok.is_some(), "refused creates spent the connection's consumer quota");
    server.shutdown().await;
}

/// AUDIT N-2. Queue ids were minted once per group and never recycled: after
/// 4095 groups had ever existed, no new queue consumer could be created.
#[tokio::test(flavor = "multi_thread")]
async fn deleted_queue_groups_give_their_queue_back() {
    let mut server = TestServerBuilder::new().spawn().await;
    let mut client = server.connect().await;
    let sid = stream(&client, b"qr").await;

    for i in 0..4200 {
        // A fresh connection before the per-connection quota binds: this
        // test is about queue ids, not quota.
        if i % 900 == 899 {
            client = server.connect().await;
        }
        let group = format!("group{i}");
        let cid = try_consumer(&client, sid, b"worker", group.as_bytes(), b"", MODE_QUEUE)
            .await
            .unwrap_or_else(|| panic!("queue consumer #{i} refused: queue ids were not recycled"));
        client.delete_consumer(cid).await.expect("delete consumer");
    }
    server.shutdown().await;
}
