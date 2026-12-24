//! What becomes of a delayed message when something happens to its stream, or
//! to the broker, before it is due.

mod test_helper;
use std::path::Path;
use std::time::Duration;

use arbitro_client_tokio::{
    AckPolicy, Client, ClientError, ConsumerBuilder, DeliverMode, StreamBuilder,
    SubscriptionHandle,
};
use arbitro_proto::error::ErrorCode;
use bytes::Bytes;
use test_helper::{TestServer, TestServerBuilder};

const DELAY_MS: u64 = 300;

async fn start(dir: &Path) -> TestServer {
    TestServerBuilder::new().data_dir(dir.to_str().unwrap()).shard_count(1).spawn().await
}

/// `max_msgs` 0 = no limit; what does not fit pushes out the oldest.
async fn stream(client: &Client, name: &[u8], max_msgs: u64) -> u32 {
    let filter = [name, b".>"].concat();
    let stream = StreamBuilder::new(name).filter(&filter).max_msgs(max_msgs);
    stream.create(client).await.unwrap()
}

async fn subscribe(client: &Client, stream: u32) -> SubscriptionHandle {
    let consumer = ConsumerBuilder::new(b"c")
        .ack_policy(AckPolicy::Explicit)
        .max_inflight(100)
        .deliver_mode(DeliverMode::Fanout)
        .ack_wait_ms(30_000)
        .create(client, stream)
        .await
        .unwrap();
    client.subscribe(stream, consumer, b"").await.unwrap()
}

/// Payloads that arrive until nothing does for well over the delay.
async fn take_all(sub: &mut SubscriptionHandle) -> Vec<Bytes> {
    let mut got = Vec::new();
    while let Ok(Some(m)) = tokio::time::timeout(Duration::from_millis(3 * DELAY_MS), sub.recv()).await {
        got.push(m.payload());
        m.ack();
    }
    got
}

async fn delay(client: &Client, stream: u32, subject: &[u8], payload: &'static [u8]) {
    let payload = Bytes::from_static(payload);
    client.publish_delayed(stream, subject, payload, DELAY_MS).await.unwrap();
}

/// Deleting a stream deletes what waits for it: a new one with its name, or
/// with its recycled id, must not get it.
#[tokio::test(flavor = "multi_thread")]
async fn it_dies_with_its_stream() {
    let dir = tempfile::tempdir().unwrap();
    let mut server = start(dir.path()).await;
    let client = server.connect().await;
    let old = stream(&client, b"old", 0).await;
    delay(&client, old, b"old.a", b"for the old one").await;
    client.delete_stream(b"old").await.unwrap();
    let new = stream(&client, b"old", 0).await;
    let mut sub = subscribe(&client, new).await;
    assert_eq!(take_all(&mut sub).await, Vec::<Bytes>::new());
    server.shutdown().await;
}

/// The same, with the broker down in between.
#[tokio::test(flavor = "multi_thread")]
async fn it_dies_with_its_stream_also_across_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let mut server = start(dir.path()).await;
    let client = server.connect().await;
    let old = stream(&client, b"old", 0).await;
    delay(&client, old, b"old.a", b"for the old one").await;
    client.delete_stream(b"old").await.unwrap();
    drop(client);
    server.shutdown().await;

    let mut server = start(dir.path()).await;
    let client = server.connect().await;
    let new = stream(&client, b"old", 0).await;
    let mut sub = subscribe(&client, new).await;
    assert_eq!(take_all(&mut sub).await, Vec::<Bytes>::new());
    server.shutdown().await;
}

/// It counts against the stream's limit like any other message.
#[tokio::test(flavor = "multi_thread")]
async fn it_pushes_out_the_oldest_of_a_full_stream() {
    let dir = tempfile::tempdir().unwrap();
    let mut server = start(dir.path()).await;
    let client = server.connect().await;
    let full = stream(&client, b"full", 2).await;
    for payload in [&b"1"[..], b"2"] {
        client.publish_wait(full, b"full.a", Bytes::from_static(payload)).await.unwrap();
    }
    delay(&client, full, b"full.a", b"3").await;
    tokio::time::sleep(Duration::from_millis(2 * DELAY_MS)).await;
    let mut sub = subscribe(&client, full).await;
    assert_eq!(take_all(&mut sub).await, ["2", "3"]);
    server.shutdown().await;
}

/// A broker that keeps everything in memory keeps this in memory too.
#[tokio::test(flavor = "multi_thread")]
async fn a_broker_without_a_directory_delays_it_all_the_same() {
    let mut server = TestServerBuilder::new().spawn().await;
    let client = server.connect().await;
    let id = stream(&client, b"mem", 0).await;
    let mut sub = subscribe(&client, id).await;
    delay(&client, id, b"mem.a", b"later").await;
    client.publish(id, b"mem.a", Bytes::from_static(b"now")).unwrap();
    assert_eq!(take_all(&mut sub).await, ["now", "later"]);
    server.shutdown().await;
}

/// The id of a message that waits is taken, also after a restart.
#[tokio::test(flavor = "multi_thread")]
async fn its_id_is_known_to_a_restarted_broker() {
    let dir = tempfile::tempdir().unwrap();
    let mut server = start(dir.path()).await;
    let client = server.connect().await;
    let ids = StreamBuilder::new(b"ids")
        .filter(b"ids.>")
        .idempotency_window_ms(60_000)
        .create(&client)
        .await
        .unwrap();
    let send = |client: Client| async move {
        let once = Bytes::from_static(b"once");
        client.publish_delayed_with_id(ids, b"ids.a", b"id-1", once, 2_000).await
    };
    send(client.clone()).await.unwrap();
    drop(client);
    server.shutdown().await;

    let mut server = start(dir.path()).await;
    let client = server.connect().await;
    let again = send(client.clone()).await;
    let refused = Err(ErrorCode::IdempotencyDuplicate);
    let code = |e| match e {
        ClientError::Broker { code } => code,
        other => panic!("{other:?}"),
    };
    assert_eq!(again.map(|_| ()).map_err(code), refused);
    server.shutdown().await;
}
