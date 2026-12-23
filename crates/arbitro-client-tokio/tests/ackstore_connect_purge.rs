//! What the ackstore forgets: every seq up to the broker's cursor, and nothing
//! above it. The broker never delivers those again.

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use arbitro_client_tokio::ackstore::wal::Wal;
use arbitro_client_tokio::ackstore::{Store, WalConfig};
use arbitro_client_tokio::{
    AckPolicy, Client, ClientConfig, ConsumerBuilder, StreamBuilder, SubscriptionHandle,
};
use arbitro_server::{ArbitroServer, Config};
use bytes::Bytes;

const TOTAL: u64 = 10;
const STREAM: &str = "purge";
const CONSUMER: &str = "worker";

/// The port listens before this returns.
async fn start_server() -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let mut server = ArbitroServer::new(Config::default().listen_addr(addr.clone()));
    server.set_listener(listener);
    tokio::spawn(async move { server.run().await.unwrap() });
    addr
}

async fn connect(addr: &str, dir: &Path) -> (Client, Arc<Wal>) {
    let wal = Wal::open(WalConfig::new(dir)).unwrap();
    let cfg = ClientConfig { addr: addr.into(), ..ClientConfig::default() };
    let client = Client::connect_with_ackstore(cfg, Arc::clone(&wal) as Arc<dyn Store>).await;
    (client.unwrap(), wal)
}

async fn subscribe(client: &Client) -> (u32, SubscriptionHandle) {
    let stream = StreamBuilder::new(STREAM.as_bytes()).filter(b"purge.>");
    let stream = stream.create(client).await.unwrap();
    let consumer = ConsumerBuilder::new(CONSUMER.as_bytes()).ack_policy(AckPolicy::Explicit);
    let consumer = consumer.create(client, stream).await.unwrap();
    let sub = client.subscribe_dedup(STREAM, CONSUMER, stream, consumer, b"").await.unwrap();
    (stream, sub)
}

async fn work(client: &Client, stream: u32, sub: &mut SubscriptionHandle) {
    for _ in 0..TOTAL {
        client.publish_wait(stream, b"purge.job", Bytes::from_static(b"x")).await.unwrap();
    }
    for _ in 0..TOTAL {
        sub.recv().await.unwrap().ack();
    }
}

/// Until the store remembers `want` seqs.
async fn remembers(wal: &Wal, want: usize) {
    let live = || wal.slot_info(STREAM, CONSUMER).unwrap().live;
    let there = async {
        while live() != want {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    let in_time = tokio::time::timeout(Duration::from_secs(10), there).await;
    assert!(in_time.is_ok(), "{} seqs instead of {want}", live());
}

#[tokio::test(flavor = "multi_thread")]
async fn what_is_acked_is_forgotten_while_the_connection_lasts() {
    let (addr, tmp) = (start_server().await, tempfile::tempdir().unwrap());
    let (client, wal) = connect(&addr, tmp.path()).await;
    let (stream, mut sub) = subscribe(&client).await;
    work(&client, stream, &mut sub).await;
    remembers(&wal, 0).await;
    client.close();
}

/// A session that died before the broker told it anything leaves its seqs.
#[tokio::test(flavor = "multi_thread")]
async fn a_new_session_forgets_what_a_dead_one_left() {
    /// An ack that the broker never got.
    const LOST: u64 = 10_000;
    let (addr, tmp) = (start_server().await, tempfile::tempdir().unwrap());
    let (client, _wal) = connect(&addr, tmp.path()).await;
    let (stream, mut sub) = subscribe(&client).await;
    work(&client, stream, &mut sub).await;
    client.close();
    client.closed().await;

    let left = Wal::open(WalConfig::new(tmp.path())).unwrap();
    let slot = left.slot(STREAM, CONSUMER).unwrap();
    for seq in (1..=TOTAL).chain([LOST]) {
        slot.record(seq).unwrap();
    }
    assert_eq!(slot.info().live as u64, TOTAL + 1);
    left.close().unwrap();
    drop((slot, left));

    let (client, wal) = connect(&addr, tmp.path()).await;
    let _sub = subscribe(&client).await;
    remembers(&wal, 1).await;
    assert_eq!(wal.slot_info(STREAM, CONSUMER).unwrap().min_seq, LOST);
    client.close();
}
