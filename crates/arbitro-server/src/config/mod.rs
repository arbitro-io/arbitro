//! Server configuration — from environment variables.

pub(crate) mod env;

use std::path::Path;
use std::str::FromStr;
use std::time::Duration;

use arbitro_proto::v2::header::MAX_FRAME_BODY_BYTES;

use crate::auth::{parse_users, AuthUser};
use crate::persistence::shard_marker;
use env::Env;

/// Server configuration.
pub struct Config {
    /// TCP listen address (default: "0.0.0.0:9898").
    pub listen_addr: String,
    /// Number of engine shards (default: CPU count). From the environment: if
    /// it is not set, as many as the data was written with.
    pub shard_count: usize,
    /// mpsc channel capacity per shard (default: 4096).
    pub channel_capacity: usize,
    /// Maximum concurrent connections (default: 10_000).
    pub max_connections: u32,
    /// Write channel capacity per connection in frames (default: 8192).
    pub write_buffer_cap: usize,
    /// Idle timeout — close connections with no activity (default: 300s).
    pub idle_timeout: Duration,
    /// Keepalive interval — send Ping if no activity (default: 30s, 0 = never;
    /// `idle_timeout` is checked at this interval, so it is off as well).
    pub keepalive_interval: Duration,
    /// How long a stop may take (default: 10s), and how long a connection that
    /// is closed has to take what is left for it.
    pub shutdown_timeout: Duration,
    /// Periodic metrics log interval (default: 5s). Set to 0 to disable.
    ///
    /// The server emits one `tracing::info!` event per interval with
    /// aggregated counters across all shards: publishes accepted, deliveries,
    /// acks, drops, and active streams/consumers/connections. Useful for
    /// observability without scraping a metrics endpoint.
    pub metrics_interval: Duration,
    /// Messages the drain reads before it sends what it has (default: 256).
    pub max_feed_per_cycle: usize,
    /// ROB-23: evict a delivery-stalled connection after its writer channel
    /// has been continuously full for this many milliseconds (default: 5000,
    /// 0 = never evict).
    ///
    /// Mirror of ROB-22 (reply path) on the DELIVERY path: a client that
    /// stops reading its socket keeps what it was given in flight, and a
    /// group it belongs to waits for it. After the window with nothing
    /// written, it is treated like one that is gone: its subscriptions are
    /// retired and what it had goes to the others, or waits for it to come
    /// back.
    pub drain_stall_evict_ms: u64,
    /// Data directory for persistence (default: "./data").
    pub data_dir: Option<String>,
    /// TLS certificate PEM file path (None = plaintext TCP).
    pub tls_cert: Option<String>,
    /// TLS private key PEM file path (required if tls_cert is set).
    pub tls_key: Option<String>,
    /// Auth token — if set, clients must send this in Hello frame (None = no auth).
    pub auth_token: Option<String>,
    /// Users with a token each (`ARBITRO_AUTH_USERS`; none = no such users).
    pub auth_users: Vec<AuthUser>,
    /// HTTP `/health` + `/ready` listen address (`ARBITRO_HEALTH_LISTEN`; None = off).
    pub health_listen: Option<String>,
    /// HTTP `/metrics` listen address (`ARBITRO_METRICS_LISTEN`; None = off).
    pub metrics_listen: Option<String>,
    /// Maximum frame body size in bytes (default: 64 MiB).
    /// Frames larger than this are rejected and the connection is dropped.
    pub max_frame_size: usize,
    /// Maximum frames per second per connection (0 = unlimited, default: 0).
    /// When set, connections that exceed this rate are throttled — the
    /// read loop sleeps until the next token is available.
    pub max_ops_per_sec: u32,
    /// Fsync/durability policy for the persistent stores (message journal +
    /// metadata command log). This is the durability knob — publishing to a
    /// disk-backed stream is only bounded by fsync when this is `Every`.
    ///
    /// - "none" (**default**): no per-write fsync. The store flushes on its own
    ///   schedule (timer / segment rotation) and on shutdown. This matches the
    ///   `Tolerant` journal's "tolerant of loss" semantics — fast, may lose the
    ///   last few writes on a hard crash.
    /// - "every": fdatasync after every write (strict durability — every write
    ///   is on disk before the OK). Opt in via `ARBITRO_FSYNC_POLICY=every`.
    pub fsync_policy: FsyncPolicy,
    /// Cluster peer addresses (comma-separated). When set with the `cluster`
    /// feature enabled, the broker boots in Clustered mode. Format:
    /// `"1@127.0.0.1:9900,2@127.0.0.1:9901,3@127.0.0.1:9902"`
    /// where the number before `@` is the peer ID.
    pub cluster_peers: Vec<(u64, String)>,
    /// This node's peer ID in the cluster (default: 1).
    pub cluster_node_id: u64,
    /// Address this node listens on for Raft traffic (default: "0.0.0.0:9900").
    pub cluster_listen: String,
    /// Max streams a single connection may create (0 = unlimited, default: 1000).
    pub max_streams_per_conn: u32,
    /// Max consumers a single connection may create (0 = unlimited, default: 1000).
    pub max_consumers_per_conn: u32,
    /// Max crons a single connection may create (0 = unlimited, default: 1000).
    pub max_crons_per_conn: u32,
    /// Max subscriptions a single connection may hold open (0 = unlimited,
    /// default: 10000). Each one rebuilds its shard's delivery snapshot.
    pub max_subscriptions_per_conn: u32,
}

/// Fsync/durability policy for the persistent stores.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FsyncPolicy {
    /// fdatasync after every write (strict durability, opt-in).
    Every,
    /// No per-write fsync — flush on the store's own schedule + shutdown
    /// (default). Fast; may lose the last few writes on a hard crash.
    None,
}

impl FromStr for FsyncPolicy {
    type Err = &'static str;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "every" => Ok(Self::Every),
            "none" => Ok(Self::None),
            _ => Err("it is 'none' or 'every'"),
        }
    }
}

impl Config {
    /// What the `ARBITRO_*` variables say, and the defaults for the rest. The
    /// error names every variable that is wrong.
    pub fn from_env() -> Result<Self, String> {
        let mut env = Env::of_process();
        let mut config = Self::default().data_dir("./data");
        config.read(&mut env);
        env.finish()?;
        config.validate()?;
        Ok(config)
    }

    fn read(&mut self, env: &mut Env) {
        env.set("ARBITRO_LISTEN", &mut self.listen_addr);
        self.data_dir = env.text("ARBITRO_DATA_DIR").or(self.data_dir.take());
        // The data may come from a machine with other CPUs. What cannot be
        // read now stops the start later.
        let dir = self.data_dir.as_deref().map(Path::new);
        if let Some(Ok(Some(written))) = dir.map(shard_marker::stored) {
            self.shard_count = written;
        }
        env.set("ARBITRO_SHARDS", &mut self.shard_count);
        env.set("ARBITRO_CHANNEL_CAPACITY", &mut self.channel_capacity);
        env.set("ARBITRO_MAX_FEED_PER_CYCLE", &mut self.max_feed_per_cycle);
        env.set("ARBITRO_DRAIN_STALL_EVICT_MS", &mut self.drain_stall_evict_ms);
        env.set("ARBITRO_MAX_CONNECTIONS", &mut self.max_connections);
        env.set("ARBITRO_WRITE_BUFFER_CAP", &mut self.write_buffer_cap);
        env.set_seconds("ARBITRO_IDLE_TIMEOUT", &mut self.idle_timeout);
        env.set_seconds("ARBITRO_KEEPALIVE_INTERVAL", &mut self.keepalive_interval);
        env.set_seconds("ARBITRO_SHUTDOWN_TIMEOUT", &mut self.shutdown_timeout);
        env.set_seconds("ARBITRO_METRICS_INTERVAL", &mut self.metrics_interval);
        env.set("ARBITRO_MAX_FRAME_SIZE", &mut self.max_frame_size);
        env.set("ARBITRO_MAX_OPS_PER_SEC", &mut self.max_ops_per_sec);
        env.set("ARBITRO_FSYNC_POLICY", &mut self.fsync_policy);
        env.set("ARBITRO_MAX_STREAMS_PER_CONN", &mut self.max_streams_per_conn);
        env.set("ARBITRO_MAX_CONSUMERS_PER_CONN", &mut self.max_consumers_per_conn);
        env.set("ARBITRO_MAX_CRONS_PER_CONN", &mut self.max_crons_per_conn);
        env.set("ARBITRO_MAX_SUBSCRIPTIONS_PER_CONN", &mut self.max_subscriptions_per_conn);
        self.health_listen = env.text("ARBITRO_HEALTH_LISTEN");
        self.metrics_listen = env.text("ARBITRO_METRICS_LISTEN");
        self.tls_cert = env.text("ARBITRO_TLS_CERT");
        self.tls_key = env.text("ARBITRO_TLS_KEY");
        self.auth_token = env.text("ARBITRO_AUTH_TOKEN");
        self.auth_users = env.read("ARBITRO_AUTH_USERS", parse_users).unwrap_or_default();
        self.cluster_peers = env.read("ARBITRO_CLUSTER_PEERS", parse_peers).unwrap_or_default();
        env.set("ARBITRO_CLUSTER_NODE_ID", &mut self.cluster_node_id);
        env.set("ARBITRO_CLUSTER_LISTEN", &mut self.cluster_listen);
    }

    /// What no broker can run with. `from_env` checks it already.
    pub fn validate(&self) -> Result<(), String> {
        let positive = [
            ("ARBITRO_SHARDS", self.shard_count),
            ("ARBITRO_CHANNEL_CAPACITY", self.channel_capacity),
            ("ARBITRO_MAX_CONNECTIONS", self.max_connections as usize),
            ("ARBITRO_WRITE_BUFFER_CAP", self.write_buffer_cap),
            ("ARBITRO_MAX_FRAME_SIZE", self.max_frame_size),
            ("ARBITRO_MAX_FEED_PER_CYCLE", self.max_feed_per_cycle),
        ];
        if let Some((name, _)) = positive.iter().find(|(_, value)| *value == 0) {
            return Err(format!("{name} must be more than 0"));
        }
        if self.max_frame_size > MAX_FRAME_BODY_BYTES {
            return Err("ARBITRO_MAX_FRAME_SIZE must be at most 256 MiB".into());
        }
        if self.tls_cert.is_some() != self.tls_key.is_some() {
            return Err("ARBITRO_TLS_CERT and ARBITRO_TLS_KEY go together".into());
        }
        if !cfg!(feature = "tls") && self.tls_cert.is_some() {
            return Err("ARBITRO_TLS_CERT: this build has no 'tls' feature".into());
        }
        if !cfg!(feature = "cluster") && !self.cluster_peers.is_empty() {
            return Err("ARBITRO_CLUSTER_PEERS: this build has no 'cluster' feature".into());
        }
        Ok(())
    }

    pub fn shard_count(mut self, count: usize) -> Self {
        self.shard_count = count;
        self
    }

    pub fn channel_capacity(mut self, cap: usize) -> Self {
        self.channel_capacity = cap;
        self
    }

    pub fn listen_addr(mut self, addr: impl Into<String>) -> Self {
        self.listen_addr = addr.into();
        self
    }

    pub fn max_connections(mut self, max: u32) -> Self {
        self.max_connections = max;
        self
    }

    pub fn max_feed_per_cycle(mut self, cap: usize) -> Self {
        self.max_feed_per_cycle = cap;
        self
    }

    pub fn write_buffer_cap(mut self, cap: usize) -> Self {
        self.write_buffer_cap = cap;
        self
    }

    pub fn drain_stall_evict_ms(mut self, ms: u64) -> Self {
        self.drain_stall_evict_ms = ms;
        self
    }

    pub fn idle_timeout(mut self, timeout: Duration) -> Self {
        self.idle_timeout = timeout;
        self
    }

    pub fn keepalive_interval(mut self, interval: Duration) -> Self {
        self.keepalive_interval = interval;
        self
    }

    pub fn shutdown_timeout(mut self, timeout: Duration) -> Self {
        self.shutdown_timeout = timeout;
        self
    }

    pub fn metrics_interval(mut self, interval: Duration) -> Self {
        self.metrics_interval = interval;
        self
    }

    pub fn data_dir(mut self, dir: impl Into<String>) -> Self {
        self.data_dir = Some(dir.into());
        self
    }

    pub fn max_frame_size(mut self, size: usize) -> Self {
        self.max_frame_size = size;
        self
    }

    pub fn max_ops_per_sec(mut self, ops: u32) -> Self {
        self.max_ops_per_sec = ops;
        self
    }

    pub fn fsync_policy(mut self, policy: FsyncPolicy) -> Self {
        self.fsync_policy = policy;
        self
    }

    pub fn max_streams_per_conn(mut self, max: u32) -> Self {
        self.max_streams_per_conn = max;
        self
    }

    pub fn max_consumers_per_conn(mut self, max: u32) -> Self {
        self.max_consumers_per_conn = max;
        self
    }

    pub fn max_crons_per_conn(mut self, max: u32) -> Self {
        self.max_crons_per_conn = max;
        self
    }

    pub fn max_subscriptions_per_conn(mut self, max: u32) -> Self {
        self.max_subscriptions_per_conn = max;
        self
    }
}

impl Default for Config {
    fn default() -> Self {
        Self {
            listen_addr: "0.0.0.0:9898".into(),
            shard_count: std::thread::available_parallelism()
                .map(|p| p.get())
                .unwrap_or(4),
            channel_capacity: 4096,
            max_feed_per_cycle: 256,
            drain_stall_evict_ms: 5000,
            max_connections: 10_000,
            write_buffer_cap: 8192,
            idle_timeout: Duration::from_secs(300),
            keepalive_interval: Duration::from_secs(30),
            shutdown_timeout: Duration::from_secs(10),
            metrics_interval: Duration::from_secs(5),
            data_dir: None,
            tls_cert: None,
            tls_key: None,
            auth_token: None,
            auth_users: Vec::new(),
            health_listen: None,
            metrics_listen: None,
            max_frame_size: 64 * 1024 * 1024,
            max_ops_per_sec: 0,
            fsync_policy: FsyncPolicy::None,
            cluster_peers: Vec::new(),
            cluster_node_id: 1,
            cluster_listen: "0.0.0.0:9900".into(),
            max_streams_per_conn: 1000,
            max_consumers_per_conn: 1000,
            max_crons_per_conn: 1000,
            max_subscriptions_per_conn: 10_000,
        }
    }
}

/// `1@127.0.0.1:9900,2@127.0.0.1:9901`
fn parse_peers(value: &str) -> Result<Vec<(u64, String)>, String> {
    let peers = value.split(',').map(str::trim).filter(|peer| !peer.is_empty());
    let parsed = peers.map(|peer| {
        let (id, addr) = peer.split_once('@')?;
        Some((id.parse().ok()?, addr.to_owned()))
    });
    let parsed: Option<_> = parsed.collect();
    parsed.ok_or_else(|| format!("{value:?} is not id@ip:port,id@ip:port"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::RefCell;

    /// Nothing else tells an operator that a variable exists.
    #[test]
    fn every_variable_is_in_the_help_and_in_the_readme() {
        thread_local!(static ASKED: RefCell<Vec<String>> = const { RefCell::new(Vec::new()) });
        let mut env = Env::of(|name| {
            ASKED.with_borrow_mut(|asked| asked.push(name.to_owned()));
            Err(std::env::VarError::NotPresent)
        });
        Config::default().read(&mut env);
        let asked = ASKED.take();
        assert!(asked.len() > 20, "{asked:?}");
        let (help, readme) = (include_str!("../help.txt"), include_str!("../../../../README.md"));
        for name in asked {
            assert!(help.contains(&name), "{name} is not in help.txt");
            assert!(readme.contains(&format!("`{name}`")), "{name} is not in README.md");
        }
    }
}
