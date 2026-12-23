//! A cluster agrees on which streams and consumers there are. It does not copy
//! messages: each stays on the node that took it.
//!
//! The nodes run in this process, over the real raft transport.

#![cfg(feature = "cluster")]

mod test_helper;
use std::sync::atomic::{AtomicU16, Ordering};
use std::time::Duration;

use arbitro_client_tokio::Client;
use arbitro_server::{ArbitroServer, Config};
use tempfile::TempDir;
use test_helper::TestServer;
use tokio::sync::watch;
use tokio::task::JoinHandle;

/// Far more than an election and a commit take.
const PATIENCE: Duration = Duration::from_secs(15);

/// An address for raft that its node can take again after a stop: below the
/// range the system gives to everybody else.
fn raft_addr() -> String {
    static NEXT: AtomicU16 = AtomicU16::new(0);
    let base = 10_000 + (std::process::id() % 1_250) as u16 * 16;
    loop {
        let addr = format!("127.0.0.1:{}", base + NEXT.fetch_add(1, Ordering::Relaxed));
        if std::net::TcpListener::bind(&addr).is_ok() {
            return addr;
        }
    }
}

struct Node {
    addr: String,
    dir: TempDir,
    running: Option<(watch::Sender<bool>, JoinHandle<std::io::Result<()>>)>,
}

struct Cluster {
    peers: Vec<(u64, String)>,
    nodes: Vec<Node>,
}

impl Cluster {
    async fn start(size: u64) -> Self {
        let peers: Vec<_> = (1..=size).map(|id| (id, raft_addr())).collect();
        let mut cluster = Cluster { peers, nodes: Vec::new() };
        for i in 0..size as usize {
            let dir = tempfile::tempdir().unwrap();
            cluster.nodes.push(Node { addr: String::new(), dir, running: None });
            cluster.join(i).await;
        }
        cluster
    }

    /// Start a node on whatever its directory holds.
    async fn join(&mut self, i: usize) {
        let (id, raft) = self.peers[i].clone();
        let node = &mut self.nodes[i];
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        node.addr = listener.local_addr().unwrap().to_string();
        let mut config = Config::default()
            .shard_count(2)
            .shutdown_timeout(Duration::from_secs(2))
            .data_dir(node.dir.path().to_str().unwrap());
        (config.cluster_node_id, config.cluster_listen) = (id, raft);
        config.cluster_peers = self.peers.clone();
        let mut server = ArbitroServer::new(config);
        server.set_listener(listener);
        let (stop, asked) = watch::channel(false);
        node.running = Some((stop, tokio::spawn(server.run_with_shutdown(asked))));
    }

    async fn leave(&mut self, i: usize) {
        let (stop, task) = self.nodes[i].running.take().expect("it runs");
        stop.send_replace(true);
        task.await.expect("a node must not panic").expect("a node must run");
    }

    async fn stop(mut self) {
        for i in 0..self.nodes.len() {
            if self.nodes[i].running.is_some() {
                self.leave(i).await;
            }
        }
    }

    async fn client(&self, i: usize) -> Client {
        TestServer::connect_to(&self.nodes[i].addr).await
    }

    /// Create a stream through the leader, as soon as there is one. The other
    /// nodes refuse.
    async fn create_stream(&self, name: &str) -> (usize, Client) {
        let mut clients = Vec::new();
        for i in 0..self.nodes.len() {
            if self.nodes[i].running.is_some() {
                clients.push((i, self.client(i).await));
            }
        }
        let creating = async {
            for (i, client) in clients.iter().cycle() {
                match try_create(client, name).await {
                    Ok(_) => return (*i, client.clone()),
                    Err(e) => println!("{name}: {e}"),
                }
            }
            unreachable!("there is no end to a cycle");
        };
        let created = tokio::time::timeout(PATIENCE, creating).await;
        created.unwrap_or_else(|_| panic!("nobody created {name}"))
    }

    /// Wait until a node has exactly these streams.
    async fn agrees(&self, i: usize, names: &[&str]) {
        let client = self.client(i).await;
        let mut seen = Vec::new();
        let agreeing = async {
            loop {
                seen = TestServer::stream_names(&client.list_streams(0, 1000).await.unwrap());
                seen.sort();
                if seen == names.iter().map(|n| n.as_bytes()).collect::<Vec<_>>() {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        };
        let agreed = tokio::time::timeout(PATIENCE, agreeing).await;
        let seen: Vec<_> = seen.iter().map(|n| String::from_utf8_lossy(n)).collect();
        assert!(agreed.is_ok(), "node {} has {seen:?}, not {names:?}", i + 1);
    }
}

async fn try_create(client: &Client, name: &str) -> Result<u32, String> {
    let filter = format!("{name}.>");
    let (name, filter) = (name.as_bytes(), filter.as_bytes());
    let resp = client.create_stream(name, filter, 0, 0, 0, 1, 0, 0, 0, 0).await;
    resp.map(|resp| TestServer::parse_id(&resp)).map_err(|e| e.to_string())
}

#[tokio::test(flavor = "multi_thread")]
async fn what_the_leader_creates_or_deletes_every_node_does() {
    let cluster = Cluster::start(3).await;
    cluster.create_stream("a").await;
    let (_, leader) = cluster.create_stream("b").await;
    for i in 0..3 {
        cluster.agrees(i, &["a", "b"]).await;
    }

    let streams = leader.list_streams(0, 1000).await.unwrap();
    let a = TestServer::find_stream_id(&streams, b"a").unwrap();
    leader.create_consumer(a, b"w", b"w", b"", 10, 1, 0, 1, 0, 0).await.unwrap();
    leader.delete_stream(b"b").await.unwrap();
    for i in 0..3 {
        // The consumer was created before the stream was deleted.
        cluster.agrees(i, &["a"]).await;
        let consumers = cluster.client(i).await.list_consumers(a, 0, 1000).await.unwrap();
        assert_eq!(TestServer::consumer_count(&consumers), 1, "node {}", i + 1);
    }
    cluster.stop().await;
}

/// Two of three go on without the third, and it catches up when it is back.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_that_was_away_catches_up() {
    let mut cluster = Cluster::start(3).await;
    cluster.create_stream("before").await;
    cluster.agrees(2, &["before"]).await;
    cluster.leave(2).await;
    cluster.create_stream("meanwhile").await;
    cluster.agrees(1, &["before", "meanwhile"]).await;
    cluster.join(2).await;
    cluster.agrees(2, &["before", "meanwhile"]).await;
    cluster.stop().await;
}

/// What was agreed on is history: a stream with the name of one that was
/// deleted keeps its messages, also when a node reads all of it again.
#[tokio::test(flavor = "multi_thread")]
async fn an_old_deletion_does_not_reach_a_newer_stream() {
    let mut cluster = Cluster::start(3).await;
    let (leader, client) = cluster.create_stream("again").await;
    client.delete_stream(b"again").await.unwrap();
    let id = try_create(&client, "again").await.unwrap();
    let resp = client.create_consumer(id, b"c", b"c", b"", 100, 1, 0, 1, 0, 0).await.unwrap();
    let consumer = TestServer::parse_id(&resp);
    for _ in 0..10 {
        client.publish_wait(id, b"again.a", "kept".into()).await.unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    drop(client);
    cluster.leave(leader).await;
    cluster.join(leader).await;
    // It has all of the past again once it knows this one.
    cluster.create_stream("news").await;
    cluster.agrees(leader, &["again", "news"]).await;

    let mut sub = cluster.client(leader).await.subscribe(id, consumer, b"").await.unwrap();
    let mut got = 0;
    while let Ok(Some(m)) = tokio::time::timeout(Duration::from_millis(300), sub.recv()).await {
        got += 1;
        m.ack();
    }
    assert_eq!(got, 10);
    cluster.stop().await;
}

/// A node that does not lead refuses a change. It must not come to it either
/// once the node leads: whoever asked was told that nothing happened.
#[tokio::test(flavor = "multi_thread")]
async fn what_was_refused_does_not_happen_later() {
    let mut cluster = Cluster::start(3).await;
    let (leader, _) = cluster.create_stream("kept").await;
    for i in (0..3).filter(|i| *i != leader) {
        cluster.agrees(i, &["kept"]).await;
        let refused = cluster.client(i).await.delete_stream(b"kept").await;
        refused.expect_err("it does not lead");
    }
    cluster.leave(leader).await;
    let (leader, _) = cluster.create_stream("news").await;
    cluster.agrees(leader, &["kept", "news"]).await;
    cluster.stop().await;
}

/// Anything else would let two halves of a cluster disagree for ever.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_alone_decides_nothing() {
    let mut cluster = Cluster::start(3).await;
    cluster.create_stream("before").await;
    cluster.agrees(0, &["before"]).await;
    cluster.leave(1).await;
    cluster.leave(2).await;
    let client = cluster.client(0).await;
    for _ in 0..3 {
        try_create(&client, "alone").await.expect_err("there is no majority");
    }
    cluster.agrees(0, &["before"]).await;
    cluster.stop().await;
}
