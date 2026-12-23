//! ShardHandle — async API wrapping mpsc::Sender + oneshot per command.
//!
//! Each method builds an owned command, sends it to the shard's channel,
//! and awaits the oneshot reply. Backpressure if channel is full.

use std::fmt;
use std::sync::Arc;

use arbitro_engine_v2::catalog::{ConsumerConfig, StreamConfig, SubscriptionConfig};
use arbitro_engine_v2::types::*;
use arbitro_engine_v2::{ConsumerStateSnapshot, EngineMetrics, MetricsSnapshot};
use tokio::sync::{mpsc, oneshot};

use crate::common::Gate;
use crate::shard::command::*;

/// Async handle to a shard worker.
#[derive(Clone)]
pub struct ShardHandle {
    shard_id: u32,
    tx: mpsc::Sender<ShardCommand>,
    /// Released on shutdown, so that a parked drain sees it.
    gate: Arc<Gate>,
    /// Shared metrics — read directly via atomic loads (F9), no shard round-trip.
    metrics: Arc<EngineMetrics>,
}

impl ShardHandle {
    pub fn new(
        shard_id: u32,
        tx: mpsc::Sender<ShardCommand>,
        gate: Arc<Gate>,
        metrics: Arc<EngineMetrics>,
    ) -> Self {
        Self {
            shard_id,
            tx,
            gate,
            metrics,
        }
    }

    pub fn shard_id(&self) -> u32 {
        self.shard_id
    }

    // ── Hot path ────────────────────────────────────────────────────────

    pub async fn ack(
        &self,
        consumer_id: ConsumerId,
        conn_id: u64,
        entries: Vec<AckEntry>,
    ) -> Result<AckReply, SendError> {
        let (tx, rx) = oneshot::channel();
        self.send(ShardCommand::Ack(AckCmd {
            consumer_id,
            conn_id,
            entries,
            reply: tx,
        }))
        .await?;
        rx.await.map_err(|_| SendError::SHARD_DOWN)
    }

    /// Ack + tombstone — permanently kill the message for all consumers.
    pub async fn ack_term(
        &self,
        consumer_id: ConsumerId,
        conn_id: u64,
        entries: Vec<AckEntry>,
    ) -> Result<AckReply, SendError> {
        let (tx, rx) = oneshot::channel();
        self.send(ShardCommand::AckTerm(AckCmd {
            consumer_id,
            conn_id,
            entries,
            reply: tx,
        }))
        .await?;
        rx.await.map_err(|_| SendError::SHARD_DOWN)
    }

    pub async fn nack(
        &self,
        consumer_id: ConsumerId,
        conn_id: u64,
        entries: Vec<AckEntry>,
        delay_ms: u32,
    ) -> Result<NackReply, SendError> {
        let (tx, rx) = oneshot::channel();
        self.send(ShardCommand::Nack(NackCmd {
            consumer_id,
            conn_id,
            entries,
            delay_ms,
            reply: tx,
        }))
        .await?;
        rx.await.map_err(|_| SendError::SHARD_DOWN)
    }

    // ── Subscription management ─────────────────────────────────────────

    pub async fn subscribe(
        &self,
        stream_config: StreamConfig,
        consumer_config: ConsumerConfig,
        subscription_config: SubscriptionConfig,
        connection_id: ConnectionId,
        deliver_policy: u8,
        start_seq: u64,
    ) -> Result<bool, SendError> {
        let (tx, rx) = oneshot::channel();
        self.send(ShardCommand::Subscribe(SubscribeCmd {
            stream_config,
            consumer_config,
            subscription_config,
            connection_id,
            deliver_policy,
            start_seq,
            reply: tx,
        }))
        .await?;
        rx.await.map_err(|_| SendError::SHARD_DOWN)
    }

    pub async fn unsubscribe(
        &self,
        connection_id: ConnectionId,
        consumer_id: ConsumerId,
        only: Option<SubscriptionId>,
    ) -> Result<bool, SendError> {
        let (tx, rx) = oneshot::channel();
        self.send(ShardCommand::Unsubscribe(UnsubscribeCmd {
            connection_id,
            consumer_id,
            only,
            reply: tx,
        }))
        .await?;
        rx.await.map_err(|_| SendError::SHARD_DOWN)
    }

    // ── Stream management ───────────────────────────────────────────────

    pub async fn create_stream(
        &self,
        config: StreamConfig,
        limits: StreamLimits,
    ) -> Result<bool, SendError> {
        let (tx, rx) = oneshot::channel();
        self.send(ShardCommand::CreateStream(CreateStreamCmd {
            config,
            limits,
            reply: tx,
        }))
        .await?;
        rx.await.map_err(|_| SendError::SHARD_DOWN)
    }

    /// Purge all messages from a stream's store. Returns the deleted count.
    pub async fn purge_stream(&self, stream_id: StreamId) -> Result<u64, SendError> {
        let (tx, rx) = oneshot::channel();
        self.send(ShardCommand::PurgeStream(PurgeStreamCmd {
            stream_id,
            reply: tx,
        }))
        .await?;
        rx.await.map_err(|_| SendError::SHARD_DOWN)
    }

    /// Drain all messages matching `subject` from a stream's store.
    /// Returns the deleted count.
    pub async fn drain_subject(
        &self,
        stream_id: StreamId,
        subject: Vec<u8>,
    ) -> Result<u64, SendError> {
        let (tx, rx) = oneshot::channel();
        self.send(ShardCommand::DrainSubject(DrainSubjectCmd {
            stream_id,
            subject,
            reply: tx,
        }))
        .await?;
        rx.await.map_err(|_| SendError::SHARD_DOWN)
    }

    /// Tombstone a single message by sequence. Returns true if found.
    pub async fn delete_message(&self, stream_id: StreamId, seq: u64) -> Result<bool, SendError> {
        let (tx, rx) = oneshot::channel();
        self.send(ShardCommand::DeleteMessage(DeleteMessageCmd {
            stream_id,
            seq,
            reply: tx,
        }))
        .await?;
        rx.await.map_err(|_| SendError::SHARD_DOWN)
    }

    pub async fn delete_stream(
        &self,
        stream_id: StreamId,
        purge_disk: bool,
    ) -> Result<bool, SendError> {
        let (tx, rx) = oneshot::channel();
        self.send(ShardCommand::DeleteStream(DeleteStreamCmd {
            stream_id,
            purge_disk,
            reply: tx,
        }))
        .await?;
        rx.await.map_err(|_| SendError::SHARD_DOWN)
    }

    // ── Consumer management ─────────────────────────────────────────────

    /// Create or ensure a consumer. See [`CreateConsumerReply`] for the
    /// reply codes and the journal tail carried alongside them.
    pub async fn create_consumer(
        &self,
        config: ConsumerConfig,
        max_subject_inflights: Vec<(Vec<u8>, u32)>,
    ) -> Result<CreateConsumerReply, SendError> {
        let (tx, rx) = oneshot::channel();
        self.send(ShardCommand::CreateConsumer(CreateConsumerCmd {
            config,
            max_subject_inflights,
            reply: tx,
        }))
        .await?;
        rx.await.map_err(|_| SendError::SHARD_DOWN)
    }

    pub async fn delete_consumer(&self, consumer_id: ConsumerId) -> Result<bool, SendError> {
        let (tx, rx) = oneshot::channel();
        self.send(ShardCommand::DeleteConsumer(DeleteConsumerCmd {
            consumer_id,
            reply: tx,
        }))
        .await?;
        rx.await.map_err(|_| SendError::SHARD_DOWN)
    }

    // ── Connection lifecycle ────────────────────────────────────────────

    pub async fn open_connection(
        &self,
        connection_id: ConnectionId,
        node_id: NodeId,
    ) -> Result<(), SendError> {
        let (tx, rx) = oneshot::channel();
        self.send(ShardCommand::OpenConnection(OpenConnectionCmd {
            connection_id,
            node_id,
            reply: tx,
        }))
        .await?;
        rx.await.map_err(|_| SendError::SHARD_DOWN)
    }

    pub async fn drain_connection(&self, connection_id: ConnectionId) -> Result<(), SendError> {
        let (tx, rx) = oneshot::channel();
        self.send(ShardCommand::DrainConnection(DrainConnectionCmd {
            connection_id,
            reply: tx,
        }))
        .await?;
        rx.await.map_err(|_| SendError::SHARD_DOWN)
    }

    // ── Bind ────────────────────────────────────────────────────────────

    pub async fn bind(
        &self,
        connection_id: ConnectionId,
        subscription_id: SubscriptionId,
    ) -> Result<(), SendError> {
        let (tx, rx) = oneshot::channel();
        self.send(ShardCommand::Bind(BindCmd {
            connection_id,
            subscription_id,
            reply: tx,
        }))
        .await?;
        rx.await.map_err(|_| SendError::SHARD_DOWN)
    }

    // ── Query ───────────────────────────────────────────────────────────

    pub async fn list_streams(&self) -> Result<ListStreamsReply, SendError> {
        let (tx, rx) = oneshot::channel();
        self.send(ShardCommand::ListStreams(ListStreamsCmd { reply: tx }))
            .await?;
        rx.await.map_err(|_| SendError::SHARD_DOWN)
    }

    pub async fn list_consumers(&self) -> Result<ListConsumersReply, SendError> {
        let (tx, rx) = oneshot::channel();
        self.send(ShardCommand::ListConsumers(ListConsumersCmd { reply: tx }))
            .await?;
        rx.await.map_err(|_| SendError::SHARD_DOWN)
    }

    pub async fn store_info(&self, stream_id: StreamId) -> Result<StoreInfoReply, SendError> {
        let (tx, rx) = oneshot::channel();
        self.send(ShardCommand::StoreInfo(StoreInfoCmd {
            stream_id,
            reply: tx,
        }))
        .await?;
        rx.await.map_err(|_| SendError::SHARD_DOWN)
    }

    /// Snapshot this shard's engine metrics. Sync — reads Arc<EngineMetrics>
    /// directly via Relaxed loads, no shard command round-trip (F9).
    #[inline]
    pub fn metrics(&self) -> MetricsSnapshot {
        self.metrics.snapshot()
    }

    /// Snapshot per-consumer live state (pending ACKs, paused flag, etc.).
    /// One round-trip per shard — operators aggregate across shards.
    pub async fn consumer_states(&self) -> Result<Vec<ConsumerStateSnapshot>, SendError> {
        let (tx, rx) = oneshot::channel();
        self.send(ShardCommand::ConsumerStates(ConsumerStatesCmd {
            reply: tx,
        }))
        .await?;
        rx.await.map_err(|_| SendError::SHARD_DOWN)
    }

    /// Get the live pending-ack count for a single consumer. Returns 0 if
    /// the consumer doesn't exist on this shard.
    pub async fn consumer_pending(&self, consumer_id: ConsumerId) -> Result<u64, SendError> {
        let (tx, rx) = oneshot::channel();
        self.send(ShardCommand::ConsumerPending(ConsumerPendingCmd {
            consumer_id,
            reply: tx,
        }))
        .await?;
        rx.await.map_err(|_| SendError::SHARD_DOWN)
    }

    // ── Admin ───────────────────────────────────────────────────────────

    pub async fn pause_consumer(&self, consumer_id: ConsumerId) -> Result<bool, SendError> {
        let (tx, rx) = oneshot::channel();
        self.send(ShardCommand::PauseConsumer(PauseConsumerCmd {
            consumer_id,
            reply: tx,
        }))
        .await?;
        rx.await.map_err(|_| SendError::SHARD_DOWN)
    }

    pub async fn resume_consumer(&self, consumer_id: ConsumerId) -> Result<bool, SendError> {
        let (tx, rx) = oneshot::channel();
        self.send(ShardCommand::ResumeConsumer(ResumeConsumerCmd {
            consumer_id,
            reply: tx,
        }))
        .await?;
        rx.await.map_err(|_| SendError::SHARD_DOWN)
    }

    // ── Internal ────────────────────────────────────────────────────────

    pub async fn send(&self, cmd: ShardCommand) -> Result<(), SendError> {
        crate::lifecycle_trace!("07_handle_send_enter", 0, 0, "frame_loop");
        self.tx.send(cmd).await.map_err(|_| SendError::SHARD_DOWN)?;
        crate::lifecycle_trace!("08_handle_send_done", 0, 0, "frame_loop");
        Ok(())
    }

    /// The replay is over: load the stream_lifecycle sidecar and get ready to
    /// serve. The inner error is why the shard cannot.
    pub async fn load_stream_lifecycle(&self) -> Result<std::io::Result<()>, SendError> {
        let (tx, rx) = oneshot::channel();
        self.send(ShardCommand::LoadStreamLifecycle(tx)).await?;
        rx.await.map_err(|_| SendError::SHARD_DOWN)
    }

    pub fn send_shutdown(&self) {
        let _ = self.tx.try_send(ShardCommand::Shutdown);
        self.gate.release();
    }
}

/// Error when the shard worker has exited.
#[derive(Debug)]
pub struct SendError;

impl SendError {
    pub const SHARD_DOWN: Self = Self;
}

impl fmt::Display for SendError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "shard worker has exited")
    }
}

impl std::error::Error for SendError {}
