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
