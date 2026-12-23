//! The command worker: owns a shard's engine and everything that is not
//! giving messages.
//!
//! One task, `&mut self`, no locks around the engine. It takes the shard's
//! commands and what the drain tells it, and tells the drain what follows.
//!
//! * `acks`, `subscriptions`, `handlers`: one method per command.
//! * `deliveries`: news from the drain, and what an engine change means to it.
//! * `snapshot`: what the drain sees.
//! * `timers`: ack deadlines, delayed nacks and everything periodic.
//! * `retention`: what a stream may keep.
//! * `lifecycle`: from replaying to serving.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Instant;

use arbitro_common::{HierarchicalTimingWheel, SharedClock};
use arbitro_engine_v2::types::*;
use arbitro_engine_v2::ArbitroEngine;
use tokio::sync::mpsc;

use crate::common::{Gate, NameRegistry};
use crate::config::FsyncPolicy;
use crate::shard::command::*;
use crate::shard::drain_events::DrainEventProducer;
use crate::shard::idempotency::SharedIdempotency;
use crate::shard::ledger::Ledger;
use crate::shard::outbox::Outbox;
use crate::shard::place::PlaceId;
use crate::shard::router::SharedStore;
use crate::shard::shared::{DrainSnapshot, NotifyConsumer, SharedCounters, SnapshotSwap};
use crate::shard::timers::{Timer, WHEEL_TICK_MS};
use crate::transport::ConnectionRegistry;

/// Taken at once if they are there: the drain is told once for all of them.
const MAX_COMMANDS: usize = 32;

/// What the shard itself knows about a stream's life. Its size limits are in
/// `NameRegistry`, where publishers read them.
#[derive(Clone, Copy, Default)]
pub(super) struct StreamRetention {
    /// 0 = a message never expires.
    pub max_age_ms: u64,
    pub policy: arbitro_proto::config::RetentionPolicy,
    /// Shard seq at which this stream was created. An older message under the
    /// same internal id belongs to a deleted stream. 0 = no filter.
    pub created_at_seq: u64,
}

/// A subscription on a connection: where the drain sends, and what for.
#[derive(Clone)]
pub(in crate::shard) struct ActiveBinding {
    pub binding_id: BindingId,
    pub connection_id: ConnectionId,
    pub consumer_id: ConsumerId,
    /// The key the match table is stamped by.
    pub subscription_id: SubscriptionId,
    /// Of its `(connection, consumer)` pair: a socket gets one copy of a
    /// message per consumer. Set when a snapshot is built.
    pub group_idx: u32,
    /// The id the client chose, on every delivery it gets.
    pub external_sub_id: u32,
    pub stream_id: StreamId,
    pub queue_id: QueueId,
    /// Where it reads from.
    pub place: PlaceId,
    pub max_inflight: u32,
    /// `AckPolicy::None`: nothing is in flight, nothing is given again.
    pub fire_and_forget: bool,
    /// To the connection's writer task. Closed: the connection is over.
    pub write_tx: mpsc::Sender<bytes::Bytes>,
}

/// What the command worker of a shard is made of.
pub(in crate::shard) struct CommandParts {
    pub engine: ArbitroEngine,
    pub counters: Arc<SharedCounters>,
    pub snapshot: Arc<SnapshotSwap<DrainSnapshot>>,
    pub store: SharedStore,
    pub gate: Arc<Gate>,
    pub registry: ConnectionRegistry,
    pub names: Arc<NameRegistry>,
    pub commands: mpsc::Receiver<ShardCommand>,
    /// From the drain.
    pub notices: NotifyConsumer,
    /// To the drain.
    pub events: DrainEventProducer,
    pub running: Arc<AtomicBool>,
    /// Of the streams of this shard. Publishers check and record in it.
    pub idempotency: SharedIdempotency,
    /// The clock that stamps messages on publish.
    pub clock: SharedClock,
    /// Where the shard keeps its files. `None` = in memory.
    pub data_path: Option<PathBuf>,
    pub fsync_policy: FsyncPolicy,
}

pub(in crate::shard) struct CommandWorker {
    pub(super) engine: ArbitroEngine,
    pub(super) counters: Arc<SharedCounters>,
    pub(super) snapshot: Arc<SnapshotSwap<DrainSnapshot>>,
    pub(super) store: SharedStore,
    pub(super) gate: Arc<Gate>,
    pub(super) registry: ConnectionRegistry,
    pub(super) names: Arc<NameRegistry>,
    pub(super) commands: mpsc::Receiver<ShardCommand>,
    pub(super) notices: NotifyConsumer,
    pub(super) outbox: Outbox,
    pub(super) running: Arc<AtomicBool>,
    pub(super) idempotency: SharedIdempotency,
    pub(super) clock: SharedClock,
    pub(super) data_path: Option<PathBuf>,
    pub(super) fsync_policy: FsyncPolicy,

    pub(super) stream_retention: HashMap<StreamId, StreamRetention, foldhash::fast::FixedState>,
    pub(super) bindings: Vec<ActiveBinding>,
    pub(super) ledger: Ledger,
    /// How often a consumer refused a message, for `max_nack`.
    pub(super) nack_counts: HashMap<(ConsumerId, u64), u32, foldhash::fast::FixedState>,
    /// Until the command log was replayed, nothing may be written to the
    /// shard's files: what is there has not been read yet.
    pub(super) replay_mode: bool,

    /// Where the milliseconds of the timers start.
    pub(super) epoch: Instant,
    pub(super) wheel: HierarchicalTimingWheel<Timer>,
    /// Reused from one expiry to the next.
    pub(super) expired: Vec<Timer>,
    pub(super) next_sweep: Instant,
    pub(super) last_progress_ms: u64,
}

impl CommandWorker {
    pub(in crate::shard) fn new(parts: CommandParts) -> Self {
        let now = Instant::now();
        Self {
            engine: parts.engine,
            counters: parts.counters,
            snapshot: parts.snapshot,
            store: parts.store,
            gate: parts.gate,
            registry: parts.registry,
            names: parts.names,
            commands: parts.commands,
            notices: parts.notices,
            outbox: Outbox::new(parts.events),
            running: parts.running,
            idempotency: parts.idempotency,
            clock: parts.clock,
            data_path: parts.data_path,
            fsync_policy: parts.fsync_policy,
            stream_retention: HashMap::default(),
            bindings: Vec::new(),
            ledger: Ledger::default(),
            nack_counts: HashMap::default(),
            replay_mode: true,
            epoch: now,
            wheel: HierarchicalTimingWheel::new(WHEEL_TICK_MS, 0),
            expired: Vec::new(),
            next_sweep: now,
            last_progress_ms: 0,
        }
    }

    pub(in crate::shard) async fn run(mut self) {
        let mut commands = Vec::with_capacity(MAX_COMMANDS);
        'serving: loop {
            self.drain_notifications();
            self.run_due();
            self.tell_drain();
            let pause = self.until_next_due();
            tokio::select! {
                n = self.commands.recv_many(&mut commands, MAX_COMMANDS) => {
                    if n == 0 {
                        break;
                    }
                    for command in commands.drain(..) {
                        match command {
                            ShardCommand::Shutdown => break 'serving,
                            command => self.dispatch_command(command),
                        }
                    }
                }
                Ok(notice) = self.notices.recv_async_send() => self.handle_notification(notice),
                _ = tokio::time::sleep(pause) => {}
            }
        }
        self.shut_down();
    }

    /// What the drain gave before now is in the engine after this.
    pub(super) fn drain_notifications(&mut self) {
        while let Some(notice) = self.notices.try_recv() {
            self.handle_notification(notice);
        }
    }

    fn shut_down(&mut self) {
        self.running.store(false, Ordering::Relaxed);
        self.gate.release();
        self.drain_notifications();
        self.save_progress();
        if let Err(e) = self.store.lock().shutdown() {
            tracing::error!(error = ?e, "store shutdown failed");
        }
    }

    fn dispatch_command(&mut self, command: ShardCommand) {
        match command {
            // One that may not ack is not told: what it holds comes again.
            ShardCommand::Ack(cmd) => _ = self.handle_ack(cmd),
            ShardCommand::Nack(cmd) => self.handle_nack(cmd),
            ShardCommand::AckTerm(cmd) => self.handle_ack_term(cmd),
            ShardCommand::AnsweredAck(cmd, reply) => _ = reply.send(self.handle_ack(cmd)),
            ShardCommand::Subscribe(cmd) => self.handle_subscribe(cmd),
            ShardCommand::Unsubscribe(cmd) => self.handle_unsubscribe(cmd),
            ShardCommand::OpenConnection(cmd) => self.handle_open_connection(cmd),
            ShardCommand::DrainConnection(cmd) => self.handle_drain_connection(cmd),
            ShardCommand::CreateStream(cmd) => self.handle_create_stream(cmd),
            ShardCommand::DeleteStream(cmd) => self.handle_delete_stream(cmd),
            ShardCommand::PurgeStream(cmd) => self.handle_purge_stream(cmd),
            ShardCommand::DrainSubject(cmd) => self.handle_drain_subject(cmd),
            ShardCommand::DeleteMessage(cmd) => self.handle_delete_message(cmd),
            ShardCommand::CreateConsumer(cmd) => self.handle_create_consumer(cmd),
            ShardCommand::DeleteConsumer(cmd) => self.handle_delete_consumer(cmd),
            ShardCommand::PauseConsumer(cmd) => self.handle_pause_consumer(cmd),
            ShardCommand::ResumeConsumer(cmd) => self.handle_resume_consumer(cmd),
            ShardCommand::ListStreams(cmd) => self.handle_list_streams(cmd),
            ShardCommand::ListConsumers(cmd) => self.handle_list_consumers(cmd),
            ShardCommand::ConsumerStates(cmd) => self.handle_consumer_states(cmd),
            ShardCommand::ConsumerPending(cmd) => self.handle_consumer_pending(cmd),
            ShardCommand::ConsumerCursor(cmd) => self.handle_consumer_cursor(cmd),
            ShardCommand::LoadStreamLifecycle(reply) => self.handle_replay_over(reply),
            // `run` ends on it.
            ShardCommand::Shutdown => {}
        }
    }
}

#[cfg(test)]
#[path = "worker_tests.rs"]
pub(super) mod tests;
