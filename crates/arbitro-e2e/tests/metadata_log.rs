//! What the metadata log owes to the next start: the same streams and
//! consumers, under the ids their messages and their progress were stored with.

mod test_helper;
use std::path::Path;
use std::time::Duration;

use arbitro_client_tokio::{AckPolicy, Client, ConsumerBuilder, StreamBuilder};
use arbitro_server::{ArbitroServer, Config};
use test_helper::{TestServer, TestServerBuilder};

async fn start(dir: &Path) -> TestServer {
    TestServerBuilder::new().data_dir(dir.to_str().unwrap()).spawn().await
}

async fn create(client: &Client, name: &str) -> u32 {
    let filter = format!("{name}.>");
    let stream = StreamBuilder::new(name.as_bytes()).filter(filter.as_bytes());
    stream.create(client).await.unwrap()
}

async fn names(client: &Client) -> Vec<String> {
    let listed = TestServer::stream_names(&client.list_streams(0, 5000).await.unwrap());
    let mut names: Vec<_> = listed.into_iter().map(|n| String::from_utf8(n).unwrap()).collect();
    names.sort();
    names
}

async fn worker(client: &Client, stream: u32) -> u32 {
    ConsumerBuilder::new(b"w")
        .ack_policy(AckPolicy::Explicit)
        .max_inflight(100)
        .ack_wait_ms(30_000)
        .create(client, stream)
        .await
        .unwrap()
}

/// What a consumer gets, acked, until nothing comes any more.
async fn take(client: &Client, stream: u32, consumer: u32) -> Vec<String> {
    let mut sub = client.subscribe(stream, consumer, b"").await.unwrap();
    let mut got = Vec::new();
    while let Ok(Some(m)) = tokio::time::timeout(Duration::from_millis(150), sub.recv()).await {
        got.push(String::from_utf8(m.payload().to_vec()).unwrap());
        m.ack();
    }
    got
}

/// Ids are given in one order and could be written down in another. The next
/// start then gave each the messages and the progress of its neighbour.
#[tokio::test(flavor = "multi_thread")]
async fn what_is_created_at_once_is_not_mixed_up_by_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let mut server = start(dir.path()).await;
    let mut creating = Vec::new();
    for c in 0..8 {
        let client = server.connect().await;
        creating.push(tokio::spawn(async move {
            for i in 0..12 {
                let name = format!("s{c}x{i}");
                let stream = create(&client, &name).await;
                worker(&client, stream).await;
                let subject = format!("{name}.a");
                client.publish_wait(stream, subject.as_bytes(), name.into()).await.unwrap();
            }
        }));
    }
    for one in creating {
        one.await.unwrap();
    }
    server.shutdown().await;

    let mut server = start(dir.path()).await;
    let client = server.connect().await;
    let mut wrong = Vec::new();
    let streams = names(&client).await;
    assert_eq!(streams.len(), 96);
    let listed = client.list_streams(0, 5000).await.unwrap();
    for name in streams {
        let stream = TestServer::find_stream_id(&listed, name.as_bytes()).unwrap();
        let consumer = worker(&client, stream).await;
        let mut sub = client.subscribe(stream, consumer, b"").await.unwrap();
        let first = tokio::time::timeout(Duration::from_secs(1), sub.recv()).await;
        let got = first.ok().flatten().map(|m| String::from_utf8(m.payload().to_vec()).unwrap());
        if got.as_deref() != Some(&name) {
            wrong.push((name, got));
        }
    }
    assert!(wrong.is_empty(), "{} of 96: {wrong:?}", wrong.len());
    server.shutdown().await;
}

/// A power cut or a full disk leaves half a record at the end. What is written
/// after it must be found by the next start.
#[tokio::test(flavor = "multi_thread")]
async fn half_a_record_does_not_hide_what_comes_after_it() {
    let dir = tempfile::tempdir().unwrap();
    let mut server = start(dir.path()).await;
    let client = server.connect().await;
    create(&client, "whole").await;
    create(&client, "half").await;
    server.shutdown().await;

    let log = dir.path().join("metadata.log");
    let bytes = std::fs::read(&log).unwrap();
    std::fs::write(&log, &bytes[..bytes.len() - 5]).unwrap();

    let mut server = start(dir.path()).await;
    let client = server.connect().await;
    assert_eq!(names(&client).await, ["whole"]);
    let after = create(&client, "after").await;
    client.publish_wait(after, b"after.a", "kept".into()).await.unwrap();
    server.shutdown().await;

    let mut server = start(dir.path()).await;
    let client = server.connect().await;
    assert_eq!(names(&client).await, ["after", "whole"]);
    let consumer = worker(&client, after).await;
    assert_eq!(take(&client, after, consumer).await, ["kept"]);
    server.shutdown().await;
}

/// `[len][crc][type, body]` of every record of a log.
fn records(log: &[u8]) -> Vec<&[u8]> {
    let mut rest = log;
    let mut records = Vec::new();
    while let Some(len) = rest.first_chunk() {
        let (record, after) = rest.split_at(8 + u32::from_le_bytes(*len) as usize);
        records.push(record);
        rest = after;
    }
    records
}

/// Without the second stream the third took its id, and lost its own messages.
/// A consumer's progress is no reason not to start.
#[tokio::test(flavor = "multi_thread")]
async fn a_broken_stream_before_others_stops_the_start() {
    let dir = tempfile::tempdir().unwrap();
    let mut server = start(dir.path()).await;
    let client = server.connect().await;
    let one = create(&client, "one").await;
    client.publish_wait(one, b"one.a", "acked".into()).await.unwrap();
    let consumer = worker(&client, one).await;
    assert_eq!(take(&client, one, consumer).await, ["acked"]);
    server.shutdown().await;
    let mut server = start(dir.path()).await;
    let client = server.connect().await;
    create(&client, "two").await;
    create(&client, "three").await;
    server.shutdown().await;

    let path = dir.path().join("metadata.log");
    let whole = std::fs::read(&path).unwrap();
    let break_the_last = |is_it: fn(u8) -> bool| {
        let all = records(&whole);
        let nth = all[..all.len() - 1].iter().rposition(|record| is_it(record[8])).unwrap();
        let end: usize = all[..=nth].iter().map(|record| record.len()).sum();
        let mut log = whole.clone();
        log[end - 1] ^= 1;
        std::fs::write(&path, &log).unwrap();
    };
    break_the_last(|kind| matches!(kind, 5 | 6));
    let mut server = start(dir.path()).await;
    assert_eq!(names(&server.connect().await).await, ["one", "three", "two"]);
    server.shutdown().await;

    break_the_last(|kind| kind == 1);
    let config = Config::default().listen_addr("127.0.0.1:0").shard_count(2);
    let again = ArbitroServer::new(config.data_dir(dir.path().to_str().unwrap())).run();
    let started = tokio::time::timeout(Duration::from_secs(5), again).await;
    let why = started.expect("it started").expect_err("it started and ended");
    assert_eq!(why.kind(), std::io::ErrorKind::InvalidData, "{why}");
}

/// Progress is written for ever, and every start reads all of it. What does
/// not count any more has to go, and the rest has to mean what it did: ids are
/// not written down, so those that are free matter as well.
#[tokio::test(flavor = "multi_thread")]
async fn a_long_log_is_cut_down_to_what_counts() {
    let dir = tempfile::tempdir().unwrap();
    let mut server = start(dir.path()).await;
    let client = server.connect().await;
    let done = create(&client, "done").await;
    create(&client, "gone").await;
    let open = create(&client, "open").await;
    client.delete_stream(b"gone").await.unwrap();
    let of_done = worker(&client, done).await;
    let gone = ConsumerBuilder::new(b"g")
        .filter(b"open.g")
        .ack_policy(AckPolicy::Explicit)
        .max_inflight(1)
        .create(&client, open)
        .await
        .unwrap();
    let of_open = ConsumerBuilder::new(b"o")
        .filter(b"open.o")
        .ack_policy(AckPolicy::Explicit)
        .max_inflight(9)
        .create(&client, open)
        .await
        .unwrap();
    client.delete_consumer(gone).await.unwrap();
    client.publish_wait(done, b"done.a", "acked".into()).await.unwrap();
    client.publish_wait(open, b"open.o", "kept".into()).await.unwrap();
    assert_eq!(take(&client, done, of_done).await, ["acked"]);
    server.shutdown().await;

    let path = dir.path().join("metadata.log");
    let mut log = std::fs::read(&path).unwrap();
    let progress = records(&log).pop().expect("the last thing written").to_vec();
    assert!(matches!(progress[8], 5 | 6), "not progress: {progress:?}");
    log.extend(progress.repeat((5 << 20) / progress.len()));
    std::fs::write(&path, &log).unwrap();

    for start_again in 1..=2 {
        let mut server = start(dir.path()).await;
        assert_eq!(names(&server.connect().await).await, ["done", "open"]);
        let now = std::fs::metadata(&path).unwrap().len();
        assert!(now < 4096, "{now} bytes left by start {start_again}");
        server.shutdown().await;
    }
    let mut server = start(dir.path()).await;
    let client = server.connect().await;
    assert_eq!(names(&client).await, ["done", "open"]);
    assert_eq!(take(&client, done, of_done).await, Vec::<String>::new());
    assert_eq!(take(&client, open, of_open).await, ["kept"]);
    // Both take the ids that were free, as they would have before.
    let new = create(&client, "new").await;
    assert_eq!(worker(&client, new).await, gone);
    let listed = client.list_consumers(new, 0, 0).await.unwrap();
    assert_eq!(u32::from_le_bytes(listed[8..12].try_into().unwrap()), 1, "the id of its stream");
    server.shutdown().await;
}

/// SEC-6 counts what a connection brought into being. Asking for the same
/// stream on every use is not that.
#[tokio::test(flavor = "multi_thread")]
async fn asking_for_a_stream_again_is_free() {
    let dir = tempfile::tempdir().unwrap();
    let mut server = start(dir.path()).await;
    let client = server.connect().await;
    create(&client, "same").await;
    let log = dir.path().join("metadata.log");
    let once = std::fs::metadata(&log).unwrap().len();
    for _ in 0..1100 {
        create(&client, "same").await;
    }
    assert_eq!(std::fs::metadata(&log).unwrap().len(), once, "there is nothing new to write");
    server.shutdown().await;
}
