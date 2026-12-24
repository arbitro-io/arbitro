//! A power cut can take the end of the message journal and leave the command
//! log, written to disk on another schedule. So can a backup of a live broker.

mod test_helper;
use std::path::Path;
use std::time::Duration;

use arbitro_client_tokio::{
    AckPolicy, Client, ConsumerBuilder, DeliverMode, StreamBuilder, SubscriptionHandle,
};
use bytes::Bytes;
use test_helper::{TestServer, TestServerBuilder};

async fn start(dir: &Path) -> TestServer {
    TestServerBuilder::new().data_dir(dir.to_str().unwrap()).shard_count(1).spawn().await
}

async fn stream(client: &Client, name: &[u8]) -> u32 {
    let filter = [name, b".>"].concat();
    StreamBuilder::new(name).filter(&filter).create(client).await.unwrap()
}

async fn subscribe(client: &Client, stream: u32) -> SubscriptionHandle {
    let consumer = ConsumerBuilder::new(b"worker")
        .ack_policy(AckPolicy::Explicit)
        .max_inflight(1000)
        .deliver_mode(DeliverMode::Fanout)
        .ack_wait_ms(30_000)
        .create(client, stream)
        .await
        .unwrap();
    client.subscribe(stream, consumer, b"").await.unwrap()
}

async fn publish(client: &Client, stream: u32, subject: &[u8], count: u32) {
    for n in 0..count {
        client.publish_wait(stream, subject, Bytes::from(n.to_string())).await.unwrap();
    }
}

/// Take and ack everything there is. Returns how many.
async fn work(sub: &mut SubscriptionHandle) -> u32 {
    let mut done = 0;
    while let Ok(Some(m)) = tokio::time::timeout(Duration::from_millis(400), sub.recv()).await {
        m.ack();
        done += 1;
    }
    done
}

/// Leave every segment in `dir` without its second half.
fn cut_the_journal(dir: &Path) {
    let mut cut = 0;
    for file in std::fs::read_dir(dir.join("shards").join("0")).unwrap() {
        let path = file.unwrap().path();
        match path.extension().and_then(|e| e.to_str()) {
            Some("log") => {
                let file = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
                let len = file.metadata().unwrap().len();
                file.set_len(len / 2).unwrap();
                cut += len;
            }
            Some("idx") => std::fs::remove_file(&path).unwrap(),
            _ => {}
        }
    }
    assert!(cut > 0, "there was no journal to cut");
}

/// What the consumer had finished and the stream's birth are both past the end
/// of what is left. New messages must not get numbers from before them.
#[tokio::test(flavor = "multi_thread")]
async fn what_is_published_after_it_is_delivered() {
    let dir = tempfile::tempdir().unwrap();
    let mut server = start(dir.path()).await;
    let client = server.connect().await;
    let old = stream(&client, b"old").await;
    let mut sub = subscribe(&client, old).await;
    publish(&client, old, b"old.a", 40).await;
    assert_eq!(work(&mut sub).await, 40);
    let young = stream(&client, b"young").await;
    drop((sub, client));
    server.shutdown().await;
    cut_the_journal(dir.path());

    let mut server = start(dir.path()).await;
    let client = server.connect().await;
    publish(&client, old, b"old.a", 10).await;
    publish(&client, young, b"young.a", 10).await;
    let mut of_old = subscribe(&client, old).await;
    let mut of_young = subscribe(&client, young).await;
    let got = (work(&mut of_old).await, work(&mut of_young).await);
    assert_eq!(got, (10, 10), "(of the old stream, of the young one)");
    server.shutdown().await;
}
