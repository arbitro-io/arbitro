//! ShardRouter — spawn shard workers, route commands by stream_id.
//!
//! Publishers get the store and the gate of a shard from here and write to it
//! themselves. Everything else goes to its command worker.

use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use arbitro_common::SharedClock;
use arbitro_engine_v2::types::StreamId;
use arbitro_engine_v2::ArbitroEngine;
use arbitro_store::{MemoryStore, Store, TolerantStore};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

use crate::common::{Gate, NameRegistry};
use crate::config::{Config, FsyncPolicy};
use crate::persistence::command_log::SharedCommandLog;
use crate::shard::drain::{DrainConfig, DrainParts, DrainWorker};
use crate::shard::drain_events::DrainEventRing;
use crate::shard::handle::ShardHandle;
use crate::shard::idempotency::{new_shared_idempotency, SharedIdempotency};
use crate::shard::shared::{DrainSnapshot, NotifyRing, SharedCounters, SnapshotSwap};
use crate::shard::worker::{CommandParts, CommandWorker};
use crate::transport::ConnectionRegistry;

/// Shared store handle — publish writes, drain reads.
/// **F2**: `parking_lot::Mutex` for faster uncontested path; no
/// `block_in_place` wrapper needed (append is a sub-µs mmap memcpy).
pub type SharedStore = Arc<parking_lot::Mutex<Box<dyn Store>>>;

/// What publishers and commands reach of a shard.
struct Shard {
    handle: ShardHandle,
    store: SharedStore,
    gate: Arc<Gate>,
    idempotency: SharedIdempotency,
    /// The drain ends when it is false.
    running: Arc<AtomicBool>,
}

/// Routes commands to the correct shard worker by stream_id.
#[derive(Clone)]
pub struct ShardRouter {
    shards: Arc<[Shard]>,
    names: Arc<NameRegistry>,
    /// The drains and command workers, for `shutdown` to wait for.
    tasks: Arc<parking_lot::Mutex<Vec<JoinHandle<()>>>>,
    /// Optional persistent command log — set when `data_dir` is configured.
    /// Used by dispatch to record metadata mutations (create/delete stream/consumer)
    /// so they survive server restarts.
    command_log: Option<SharedCommandLog>,
    /// Shared monotonic millisecond clock (F7). Replaces per-publish
    /// `SystemTime::now()` syscalls with a single relaxed atomic load.
    clock: SharedClock,
    /// F37: 1-second TTL cache for `list_streams` / `list_consumers`
    /// fan-out replies. Cold-path RPCs that fan out to every shard;
    /// caching avoids paying the 16-shard round-trip on every call from
    /// dashboards / health checks. Lock contention is irrelevant —
    /// these RPCs are not on any hot path.
    list_cache: Arc<parking_lot::Mutex<ListCache>>,
    /// To the replication loop, when clustered. Nothing publishes to it yet.
    #[cfg(feature = "cluster")]
    replication_tx: Arc<
        parking_lot::Mutex<Option<mpsc::Sender<crate::cluster::replication::ReplicationBatch>>>,
    >,
}

/// F37 — list_streams / list_consumers TTL cache. 1-second freshness
/// window. Built lazily on read; the cache is invalidated by the next
/// expiry, no explicit eviction on writes (create/delete) needed.
#[derive(Default)]
struct ListCache {
    streams: Option<(Instant, Arc<Vec<(u32, Vec<u8>)>>)>,
    consumers: Option<(Instant, Arc<Vec<(u32, u32, u32, bool)>>)>,
}

impl ShardRouter {
    /// F37: cache duration. Picked so that operator dashboards (1Hz
    /// poll) see ~1 cache miss per second per shard cluster, but
    /// scripts hammering `list_streams` don't fan out N×.
    const LIST_CACHE_TTL: Duration = Duration::from_secs(1);

    /// Return a cached `list_streams` aggregate if fresh.
    /// The caller falls back to the fan-out path on `None`.
    #[inline]
    pub fn cached_list_streams(&self) -> Option<Arc<Vec<(u32, Vec<u8>)>>> {
        let guard = self.list_cache.lock();
        if let Some((ts, v)) = guard.streams.as_ref() {
            if ts.elapsed() < Self::LIST_CACHE_TTL {
                return Some(Arc::clone(v));
            }
        }
        None
    }

    /// Store a freshly-built aggregate. Replaces any existing entry.
    #[inline]
    pub fn store_list_streams(&self, v: Vec<(u32, Vec<u8>)>) -> Arc<Vec<(u32, Vec<u8>)>> {
        let v = Arc::new(v);
        self.list_cache.lock().streams = Some((Instant::now(), Arc::clone(&v)));
        v
    }

    /// Cached `list_consumers` aggregate if fresh.
    #[inline]
    pub fn cached_list_consumers(&self) -> Option<Arc<Vec<(u32, u32, u32, bool)>>> {
        let guard = self.list_cache.lock();
        if let Some((ts, v)) = guard.consumers.as_ref() {
            if ts.elapsed() < Self::LIST_CACHE_TTL {
                return Some(Arc::clone(v));
            }
        }
        None
    }

    #[inline]
    pub fn store_list_consumers(
        &self,
        v: Vec<(u32, u32, u32, bool)>,
    ) -> Arc<Vec<(u32, u32, u32, bool)>> {
        let v = Arc::new(v);
        self.list_cache.lock().consumers = Some((Instant::now(), Arc::clone(&v)));
        v
    }

    /// Invalidate both list caches. Called from create/delete paths so
    /// the next `list_streams` / `list_consumers` reflects the write.
    #[inline]
    pub fn invalidate_list_cache(&self) {
        let mut g = self.list_cache.lock();
        g.streams = None;
        g.consumers = None;
    }
}

impl ShardRouter {
    /// Spawn the shards: a drain and a command worker each.
    pub fn spawn(config: &Config, registry: &ConnectionRegistry) -> Self {
        let names = Arc::new(NameRegistry::new());
        let clock = spawn_clock();
        let mut tasks = Vec::with_capacity(2 * config.shard_count);
        let shards = (0..config.shard_count)
            .map(|id| spawn_shard(id, config, registry, &names, &clock, &mut tasks))
            .collect();
        Self {
            shards,
            names,
            tasks: Arc::new(parking_lot::Mutex::new(tasks)),
            command_log: None,
            clock,
            list_cache: Arc::default(),
            #[cfg(feature = "cluster")]
            replication_tx: Arc::default(),
        }
    }

    /// Cached "now" in milliseconds since the UNIX epoch. Hot path —
    /// one relaxed atomic load. See `arbitro_common::SharedClock`.
    #[inline(always)]
    pub fn now_ms(&self) -> u64 {
        self.clock.now_ms()
    }

    /// Clone the shared clock — used by callers that want their own handle.
    #[inline]
    pub fn clock(&self) -> SharedClock {
        self.clock.clone()
    }

    /// Wire the persistent command log. Called by `ArbitroServer::set_command_log`
    /// before `run()`. After this, metadata mutations are recorded to the log.
    pub fn set_command_log(&mut self, log: SharedCommandLog) {
        self.command_log = Some(log);
    }

    /// Return a reference to the command log, if configured.
    #[inline]
    pub fn command_log(&self) -> Option<&SharedCommandLog> {
        self.command_log.as_ref()
    }

    #[inline]
    pub fn names(&self) -> &Arc<NameRegistry> {
        &self.names
    }

    #[inline]
    fn of(&self, stream_id: StreamId) -> &Shard {
        &self.shards[stream_id.raw() as usize % self.shards.len()]
    }

    #[inline]
    pub fn store_for(&self, stream_id: StreamId) -> &SharedStore {
        &self.of(stream_id).store
    }

    /// Open every shard's store and read back what it holds. Before anything
    /// else touches them: a store that cannot open must stop the boot, not
    /// lose what is published to it.
    pub(crate) fn open_stores(&self) -> std::io::Result<()> {
        for (shard, Shard { store, .. }) in self.shards.iter().enumerate() {
            store.lock().init().map_err(|e| {
                tracing::error!(shard, error = %e, "cannot open the message store");
                std::io::Error::other(e)
            })?;
        }
        Ok(())
    }

    #[inline]
    pub fn gate_for(&self, stream_id: StreamId) -> &Arc<Gate> {
        &self.of(stream_id).gate
    }

    /// The message ids seen by the streams of a shard. Publishing checks and
    /// records in it when the stream has `idempotency_window_ms > 0`.
    #[inline]
    pub fn idempotency_for(&self, stream_id: StreamId) -> &SharedIdempotency {
        &self.of(stream_id).idempotency
    }

    #[inline]
    pub fn shard_for(&self, stream_id: StreamId) -> &ShardHandle {
        &self.of(stream_id).handle
    }

    #[inline]
    pub fn shard(&self, index: usize) -> &ShardHandle {
        &self.shards[index].handle
    }

    #[inline]
    pub fn shard_count(&self) -> usize {
        self.shards.len()
    }

    /// Set the replication sender. Called once during cluster boot in
    /// `server.rs` after the `replication_loop` task is spawned.
    #[cfg(feature = "cluster")]
    pub fn set_replication_tx(
        &self,
        tx: mpsc::Sender<crate::cluster::replication::ReplicationBatch>,
    ) {
        *self.replication_tx.lock() = Some(tx);
    }

    /// Returns when every shard has written down what it knows and closed its
    /// store.
    pub async fn shutdown(&self) {
        for (id, shard) in self.shards.iter().enumerate() {
            if shard.handle.send_shutdown().await.is_err() {
                // Its command worker is gone and cannot end the drain.
                tracing::warn!(shard = id, "command worker had already stopped");
                shard.running.store(false, Ordering::Relaxed);
                shard.gate.release();
            }
        }
        let tasks = std::mem::take(&mut *self.tasks.lock());
        for task in tasks {
            // `supervise` logged how it ended.
            let _ = task.await;
        }
    }
}

/// Refreshes the cached millisecond timestamp at ~1000 Hz. Hot paths read it
/// with one relaxed atomic load (~1 ns) instead of paying the
/// `SystemTime::now()` syscall (~25–50 ns on Linux, more on Windows).
fn spawn_clock() -> SharedClock {
    let clock = SharedClock::new();
    let clk = clock.clone();
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_millis(1));
        loop {
            interval.tick().await;
            clk.refresh();
        }
    });
    clock
}

fn spawn_shard(
    id: usize,
    config: &Config,
    registry: &ConnectionRegistry,
    names: &Arc<NameRegistry>,
    clock: &SharedClock,
    tasks: &mut Vec<JoinHandle<()>>,
) -> Shard {
    let engine = ArbitroEngine::new();
    let (tx, commands) = mpsc::channel(config.channel_capacity);
    let (mut told, notices, _) = NotifyRing::new(1);
    let (events, heard) = DrainEventRing::new();
    let data_dir = config.data_dir.as_ref().map(PathBuf::from);
    let data_path = data_dir.map(|dir| dir.join("shards").join(id.to_string()));
    let counters = Arc::new(SharedCounters::new());
    let snapshot = Arc::new(SnapshotSwap::new(DrainSnapshot::empty()));
    let shard = Shard {
        handle: ShardHandle::new(id as u32, tx, engine.metrics_arc()),
        store: Arc::new(parking_lot::Mutex::new(new_store(config, data_path.clone()))),
        gate: Arc::new(Gate::new()),
        idempotency: new_shared_idempotency(),
        running: Arc::new(AtomicBool::new(true)),
    };
    let drain = DrainWorker::new(DrainParts {
        shard_id: id as u32,
        counters: Arc::clone(&counters),
        snapshot: Arc::clone(&snapshot),
        store: Arc::clone(&shard.store),
        gate: Arc::clone(&shard.gate),
        names: Arc::clone(names),
        config: DrainConfig {
            max_feed: config.max_feed_per_cycle,
            stall_evict_ms: config.drain_stall_evict_ms,
        },
        running: Arc::clone(&shard.running),
        notices: told.pop().expect("NotifyRing::new(1) yields exactly one producer"),
        events: heard,
        clock: clock.clone(),
    });
    let worker = CommandWorker::new(CommandParts {
        engine,
        counters,
        snapshot,
        store: Arc::clone(&shard.store),
        gate: Arc::clone(&shard.gate),
        registry: registry.clone(),
        names: Arc::clone(names),
        commands,
        notices,
        events,
        running: Arc::clone(&shard.running),
        idempotency: Arc::clone(&shard.idempotency),
        clock: clock.clone(),
        data_path,
    });
    tasks.push(supervise("drain", id, tokio::spawn(drain.run())));
    tasks.push(supervise("command worker", id, tokio::spawn(worker.run())));
    shard
}

fn new_store(config: &Config, path: Option<PathBuf>) -> Box<dyn Store> {
    let Some(path) = path else {
        return Box::new(MemoryStore::new());
    };
    let mut store = TolerantStore::new(path);
    // SEC-8: the journal goes by the operator's policy too.
    store.set_fsync_policy(match config.fsync_policy {
        FsyncPolicy::Every => arbitro_store::FsyncPolicy::EveryWrite,
        FsyncPolicy::None => arbitro_store::FsyncPolicy::None,
    });
    Box::new(store)
}

/// M15: a shard task that panics leaves a dead shard behind. Say it.
fn supervise(name: &'static str, shard: usize, task: JoinHandle<()>) -> JoinHandle<()> {
    tokio::spawn(async move {
        match task.await {
            Ok(()) => tracing::debug!(shard, "{name} exited cleanly"),
            Err(e) => tracing::error!(shard, "{name} died: {e}"),
        }
    })
}
