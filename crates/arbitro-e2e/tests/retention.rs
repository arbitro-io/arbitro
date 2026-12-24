//! What a stream keeps: `max_msgs`, `max_bytes`, `max_age` and work queues.

mod test_helper;
use std::time::Duration;

use arbitro_client_tokio::{
    AckPolicy, BatchEntry, Client, ConsumerBuilder, DeliverMode, Message, RetentionPolicy,
    StreamBuilder, SubscriptionHandle,
};
use bytes::Bytes;
use test_helper::{TestServer, TestServerBuilder};

/// Limits of a stream under test. Everything else keeps its default.
#[derive(Default)]
struct Limits {
    max_msgs: u64,
    max_bytes: u64,
    max_age_secs: u64,
    retention: RetentionPolicy,
}

async fn stream(client: &Client, name: &[u8], limits: Limits) -> u32 {
    StreamBuilder::new(name)
        .filter(name)
        .max_msgs(limits.max_msgs)
        .max_bytes(limits.max_bytes)
        .max_age_secs(limits.max_age_secs)
        .retention(limits.retention)
        .create(client)
        .await
        .unwrap()
}

async fn publish(client: &Client, stream: u32, subject: &[u8], numbers: std::ops::Range<u32>) {
    for n in numbers {
        let payload = Bytes::from(format!("{n:04}"));
        client.publish_wait(stream, subject, payload).await.unwrap();
    }
}

/// Every message a new consumer gets, from the oldest, until none comes. An
/// ack counts only while the handle lives.
async fn read_all(
    client: &Client,
    stream: u32,
    consumer: &[u8],
) -> (Vec<Message>, SubscriptionHandle) {
    let consumer = ConsumerBuilder::new(consumer)
        .ack_policy(AckPolicy::Explicit)
        .max_inflight(1000)
        .deliver_mode(DeliverMode::Fanout)
        .ack_wait_ms(30_000)
        .create(client, stream)
        .await
        .unwrap();
    let mut handle = client.subscribe(stream, consumer, b"").await.unwrap();
    let mut got = Vec::new();
    while let Ok(Some(m)) = tokio::time::timeout(Duration::from_millis(300), handle.recv()).await {
        got.push(m);
    }
    (got, handle)
}

fn numbers(messages: &[Message]) -> Vec<u32> {
    let number = |m: &Message| std::str::from_utf8(m.data()).unwrap().parse().unwrap();
    messages.iter().map(number).collect()
}

/// Acks leave in batches and are not answered: give them time to land.
async fn ack(messages: &[Message]) {
    messages.iter().for_each(Message::ack);
    tokio::time::sleep(Duration::from_millis(200)).await;
}

/// How many messages the stream holds, deleting them.
async fn count_by_purging(client: &Client, name: &[u8]) -> u32 {
    TestServer::parse_id(&client.purge_stream(name).await.unwrap())
}

/// `DiscardPolicy::Old`, the default: a full stream drops its oldest.
#[tokio::test(flavor = "multi_thread")]
async fn a_full_stream_drops_its_oldest_messages() {
    let mut server = TestServerBuilder::new().shard_count(1).spawn().await;
    let client = server.connect().await;

    let by_count = Limits { max_msgs: 10, ..Limits::default() };
    let by_count = stream(&client, b"count", by_count).await;
    publish(&client, by_count, b"count", 0..25).await;
    let (got, _) = read_all(&client, by_count, b"a").await;
    assert_eq!(numbers(&got), (15..25).collect::<Vec<_>>());

    // Subject and payload take 9 bytes a message.
    let by_bytes = Limits { max_bytes: 40, ..Limits::default() };
    let by_bytes = stream(&client, b"bytes", by_bytes).await;
    let payloads: Vec<String> = (0..25).map(|n| format!("{n:04}")).collect();
    let batch: Vec<_> = payloads
        .iter()
        .map(|p| BatchEntry::new(b"bytes", Bytes::from(p.clone())))
        .collect();
    client.publish_batch_wait(by_bytes, &batch).await.unwrap();
    let (got, _) = read_all(&client, by_bytes, b"b").await;
    assert_eq!(numbers(&got), [21, 22, 23, 24]);
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_expired_message_is_not_delivered() {
    let mut server = TestServerBuilder::new().spawn().await;
    let client = server.connect().await;
    let aged = Limits { max_age_secs: 1, ..Limits::default() };
    let aged = stream(&client, b"aged", aged).await;
    publish(&client, aged, b"aged", 0..3).await;
    tokio::time::sleep(Duration::from_millis(1100)).await;
    publish(&client, aged, b"aged", 3..4).await;
    let (got, _) = read_all(&client, aged, b"late").await;
    assert_eq!(numbers(&got), [3]);
    server.shutdown().await;
}

/// An acked message leaves the queue for good; an unacked one stays.
#[tokio::test(flavor = "multi_thread")]
async fn a_work_queue_deletes_what_is_acked() {
    let dir = tempfile::tempdir().unwrap();
    let dir = dir.path().to_str().unwrap();
    let mut server = TestServerBuilder::new().data_dir(dir).spawn().await;
    let client = server.connect().await;
    let limits = Limits { retention: RetentionPolicy::WorkQueue, ..Limits::default() };
    let jobs = stream(&client, b"jobs", limits).await;
    publish(&client, jobs, b"jobs", 0..5).await;

    let (got, _held) = read_all(&client, jobs, b"worker").await;
    assert_eq!(numbers(&got), [0, 1, 2, 3, 4]);
    ack(&got[..3]).await;
    server.shutdown().await;

    let mut server = TestServerBuilder::new().data_dir(dir).spawn().await;
    let client = server.connect().await;
    let resp = client.list_streams(0, 10).await.unwrap();
    let jobs = TestServer::find_stream_id(&resp, b"jobs").unwrap();
    let (left, _) = read_all(&client, jobs, b"another").await;
    assert_eq!(numbers(&left), [3, 4]);
    assert_eq!(count_by_purging(&client, b"jobs").await, 2);
    server.shutdown().await;
}

/// `retention: limits` keeps acked messages for the next consumer.
#[tokio::test(flavor = "multi_thread")]
async fn a_plain_stream_keeps_what_is_acked() {
    let mut server = TestServerBuilder::new().spawn().await;
    let client = server.connect().await;
    let log = stream(&client, b"log", Limits::default()).await;
    publish(&client, log, b"log", 0..5).await;
    let (got, _held) = read_all(&client, log, b"one").await;
    ack(&got).await;
    assert_eq!(count_by_purging(&client, b"log").await, 5);
    server.shutdown().await;
}
