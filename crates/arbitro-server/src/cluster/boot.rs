//! Starting this node of a cluster: consensus, the changes it commits, and
//! what will copy the messages one day.

use std::collections::HashMap;
use std::io;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use arbitro_raft::{
    validate_node_config, ArbitroRaft, BootstrapPeer, ClusterId, LimitsConfig, NodeConfig,
    NoopStateMachine, PeerId, RaftNode, TimingConfig,
};
use tokio::sync::{mpsc, watch};
use tokio::task::JoinSet;

use super::agreement::{Agreement, Applier, Position};
use super::replication::{
    follower_replication_loop, isr_tick_loop, replication_loop, IsrTracker,
};
use super::security::ClusterSecurityConfig;
use super::storage::{FileRaftStorage, SharedRaftStorage};
use super::transport::{ClusterTransportLimits, TcpRaftTransport};
use crate::config::Config;
use crate::shard::ShardRouter;

/// L10: a leader hands over before it stops, but a stuck handover does not
/// hold the broker.
const DRAIN_TIMEOUT: Duration = Duration::from_secs(5);

/// Batches waiting to be sent to the followers.
const REPLICATION_QUEUE: usize = 4096;

/// A follower not heard from for this long is not in sync.
const ISR_TIMEOUT: Duration = Duration::from_secs(10);

/// Join the cluster of `config.cluster_peers`, or none if there are none. Its
/// tasks go into `tasks`: the broker waits for the leader to hand over.
pub(crate) async fn start(
    config: &Config,
    router: &ShardRouter,
    tasks: &mut JoinSet<()>,
    shutdown: &watch::Receiver<bool>,
) -> io::Result<Option<Arc<Agreement>>> {
    if config.cluster_peers.is_empty() {
        return Ok(None);
    }
    tracing::info!(
        node_id = config.cluster_node_id,
        peers = ?config.cluster_peers,
        listen = %config.cluster_listen,
        "cluster mode: initializing Raft node"
    );
    let peers = peer_addresses(config)?;
    let peer_id = PeerId(config.cluster_node_id);
    let node = node_config(peer_id, &peers);
    validate_node_config(&node).map_err(|e| failed("invalid raft config", e))?;
    let peers: HashMap<PeerId, SocketAddr> = peers.into_iter().collect();

    // A node that forgets what it voted for breaks the cluster.
    let dir = config.data_dir.as_deref().ok_or_else(|| failed("a cluster", "needs a data_dir"))?;
    let dir = Path::new(dir).join("raft");
    std::fs::create_dir_all(&dir)?;
    // The node writes what the applier reads.
    let storage = FileRaftStorage::new(&dir).map_err(|e| failed("cannot open raft storage", e))?;
    let storage = Arc::new(storage);
    let done = Position::open(dir.join("applied"))?;
    done.can_go_on(&storage).map_err(|e| failed("cannot go on with the raft log", e))?;

    // D1 mTLS and D2 identity binding; plaintext without their variables.
    let security = ClusterSecurityConfig::from_env()
        .map_err(|e| failed("invalid cluster security configuration", e))?;
    let transport = TcpRaftTransport::new_with_limits(
        parse_address("ARBITRO_CLUSTER_LISTEN", &config.cluster_listen)?,
        peers.clone(),
        security,
        ClusterTransportLimits::from_env()
            .map_err(|e| failed("invalid cluster transport limits", e))?,
    )
    .await
    .map_err(|e| failed("cannot create the raft transport", e))?;
    // The frames that carry messages come apart from those of the consensus.
    let messages = transport
        .take_replication_rx()
        .ok_or_else(|| io::Error::other("the raft transport gave its messages to someone else"))?;

    let node = RaftNode::new(node, SharedRaftStorage(Arc::clone(&storage)), transport)
        .map_err(|e| failed("cannot create the raft node", e))?;
    // What is committed is carried out by the applier, not by the node.
    let raft = ArbitroRaft::new(node, NoopStateMachine);
    let agreement = Arc::new(Agreement::new(raft.client_handle(), peer_id));
    let applier = Applier {
        storage,
        commit_index: raft.commit_index_observer(),
        agreement: Arc::clone(&agreement),
        router: router.clone(),
        done,
    };
    tasks.spawn(run_raft(raft, shutdown.clone()));
    tasks.spawn(applier.run(shutdown.clone()));

    start_replication(router, peer_id, peers, messages, tasks, shutdown);
    tracing::info!(node_id = peer_id.0, "raft node started");
    Ok(Some(agreement))
}

fn node_config(node_id: PeerId, peers: &[(PeerId, SocketAddr)]) -> NodeConfig {
    let bootstrap = peers.iter().map(|&(id, addr)| BootstrapPeer { id, addr });
    NodeConfig {
        cluster_id: ClusterId(1),
        node_id,
        peers: peers.iter().map(|&(id, _)| id).collect(),
        // A13: every node starts as a voter.
        learners: Vec::new(),
        bootstrap_peers: bootstrap.collect(),
        timing: TimingConfig {
            heartbeat_ms: 50,
            election_min_ms: 150,
            election_max_ms: 1000,
        },
        limits: LimitsConfig {
            // Raft would put a snapshot in the place of old changes, and its
            // state machine has none to give to a node that needs them.
            compaction_threshold_entries: 0,
            compaction_threshold_bytes: 0,
            // A node that does not lead keeps these, given up on or not.
            client_mailbox_capacity: 256,
            ..LimitsConfig::default()
        },
    }
}

async fn run_raft(
    mut raft: ArbitroRaft<SharedRaftStorage, TcpRaftTransport, NoopStateMachine>,
    mut shutdown: watch::Receiver<bool>,
) {
    tokio::select! {
        ended = raft.run() => {
            if let Err(e) = ended {
                tracing::error!(error = %e, "raft node stopped");
            }
            return;
        }
        _ = shutdown.changed() => {}
    }
    tracing::info!("raft node shutting down: draining (leadership handoff)");
    match tokio::time::timeout(DRAIN_TIMEOUT, raft.drain()).await {
        Ok(Ok(())) => tracing::info!("raft drain complete"),
        Ok(Err(e)) => tracing::error!(error = %e, "raft drain failed; stopping anyway"),
        Err(_) => tracing::warn!("raft drain timed out; stopping anyway"),
    }
}

/// The way messages will take to the other nodes. See `cluster`: nobody sends
/// any yet.
fn start_replication(
    router: &ShardRouter,
    PeerId(node_id): PeerId,
    peers: HashMap<PeerId, SocketAddr>,
    messages: mpsc::Receiver<Vec<u8>>,
    tasks: &mut JoinSet<()>,
    shutdown: &watch::Receiver<bool>,
) {
    let (outgoing, batches) = mpsc::channel(REPLICATION_QUEUE);
    router.set_replication_tx(outgoing);
    tasks.spawn(replication_loop(batches, node_id, peers.clone(), shutdown.clone()));
    let follower = router.clone();
    tasks.spawn(follower_replication_loop(messages, follower, node_id, peers, shutdown.clone()));
    let in_sync = Arc::new(parking_lot::Mutex::new(IsrTracker::new(ISR_TIMEOUT)));
    tasks.spawn(isr_tick_loop(in_sync, node_id, shutdown.clone()));
    tracing::warn!(
        node_id,
        "this cluster shares its streams and consumers, not their messages: a node that is lost \
         takes those it had with it"
    );
}

fn peer_addresses(config: &Config) -> io::Result<Vec<(PeerId, SocketAddr)>> {
    let peers = config.cluster_peers.iter();
    let parsed = peers.map(|(id, addr)| {
        Ok((PeerId(*id), parse_address("ARBITRO_CLUSTER_PEERS", addr)?))
    });
    parsed.collect()
}

fn parse_address(variable: &str, addr: &str) -> io::Result<SocketAddr> {
    addr.parse().map_err(|e| failed(&format!("{variable}: {addr:?}"), e))
}

fn failed(what: &str, e: impl std::fmt::Display) -> io::Error {
    tracing::error!(error = %e, "{what}");
    io::Error::new(io::ErrorKind::InvalidInput, format!("{what}: {e}"))
}
