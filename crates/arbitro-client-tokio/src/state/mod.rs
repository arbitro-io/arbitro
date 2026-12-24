//! Shared client state — `Inner` plus all sub-modules.
//!
//! `Inner` is the single owner of all mutable state (producers, pending
//! map, subscriptions, outbound queue, heartbeat timestamp).  It lives in
//! an `Arc` shared by every `Client` clone and every spawned task.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Instant;

use arbitro_proto::v2::cold::ColdBody;
use bytes::Bytes;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

use crate::config::ClientConfig;
use crate::consume::message::{AckCmd, NackCmd};
use crate::error::{ClientError, RequestResult};
use crate::metrics::ClientMetrics;
use crate::state::backlog::{Backlog, Mark};
use crate::state::pending::{Pending, ReplySlot};
use crate::state::seq::{SeqAllocator, SubIdAllocator};
use crate::state::subscriptions::Subscriptions;
use crate::transport::frame::WritePool;
use crate::transport::sender::Outbound;

pub(crate) mod backlog;
mod matcher;
pub(crate) mod pending;
pub(crate) mod seq;
pub(crate) mod subscriptions;

/// All mutable state shared across sessions and tasks.
pub(crate) struct Inner {
    /// Static configuration (addr, reconnect policy, keep-alive timings).
    pub(crate) cfg: ClientConfig,
    /// Shared pool of write producers.  Publish callers lease a slot for the
    /// duration of a single `try_send`; the long-lived background tasks
    /// (heartbeat, sender) hold a dedicated lease for their whole lifetime.
    pub(crate) pool: Arc<WritePool>,
    /// In-flight request-reply correlation (`seq → OneShotAsyncSender`).
    pub(crate) pending: Arc<Pending>,
    /// Monotonic u64 sequence counter.
    pub(crate) seq_alloc: SeqAllocator,
    /// Monotonic subscription-id counter, connection-scoped.
    pub(crate) sub_id_alloc: SubIdAllocator,
    /// Root cancellation token — cancelled on `Client::close()` or drop.
    pub(crate) cancel: CancellationToken,
    /// The tasks holding a write lease. A closing session waits for them to
    /// hand over what they have.
    pub(crate) tasks: TaskTracker,
    /// Cancelled once the connection task is gone, queues flushed or not.
    pub(crate) ended: CancellationToken,
    /// Session-scoped cancel — set by the reconnect loop on each new session,
    /// cancelled by the heartbeat watchdog on stale pong. Never cancels the
    /// client-level `cancel`, so reconnect keeps running.
    pub(crate) session_cancel: Mutex<Option<CancellationToken>>,
    /// Active subscriptions: `subscription_id → delivery channel + replay body`.
    pub(crate) subscriptions: Subscriptions,
    /// What the subscriptions hold, and whether the reader should go on.
    pub(crate) backlog: Arc<Backlog>,
    /// Into the sender task: all that must leave, in this order. Unbounded,
    /// because nothing else keeps it: there is at most one ack or nack per
    /// message the application holds, and a frame per caller or handle.
    outbound: mpsc::UnboundedSender<Outbound>,
    /// [`Inner::now_ns`] of the last received `Pong` (or of the start of the
    /// session).  Updated by reader task; read by heartbeat watchdog.
    pub(crate) last_pong_ns: AtomicU64,
    /// [`Inner::now_ns`] of the last `Ping` sent; the next `Pong` answers it.
    pub(crate) last_ping_ns: AtomicU64,
    /// Atomic client counters — shared with hot-path tasks for cheap
    /// `fetch_add(Relaxed)` observability. See [`crate::metrics`].
    pub(crate) metrics: ClientMetrics,
    /// Active cron job handlers — keyed by name, used by dispatch + reconnect.
    pub(crate) cron_state: crate::cron::CronState,
    /// Optional durable redelivery-dedup store (WAL). `None` unless the caller
    /// enables persistence via [`crate::config::ClientConfig::ack_store`].
    /// Replaces the old SQLite cold tier.
    pub(crate) ack_store: Option<Arc<dyn crate::ackstore::Store>>,
}

impl Inner {
    /// The other end of the queue is for the sender task.
    pub(crate) fn new(
        cfg: ClientConfig,
        pool: Arc<WritePool>,
        ack_store: Option<Arc<dyn crate::ackstore::Store>>,
    ) -> (Arc<Self>, mpsc::UnboundedReceiver<Outbound>) {
        let (outbound, queue) = mpsc::unbounded_channel();
        let backlog = Arc::new(Backlog::new(cfg.max_buffered_bytes));
        let inner = Arc::new(Self {
            cfg,
            pool,
            pending: Arc::new(Pending::new()),
            seq_alloc: SeqAllocator::new(),
            sub_id_alloc: SubIdAllocator::new(),
            cancel: CancellationToken::new(),
            tasks: TaskTracker::new(),
            ended: CancellationToken::new(),
            session_cancel: Mutex::new(None),
            subscriptions: Subscriptions::new(Arc::clone(&backlog)),
            backlog,
            outbound,
            last_pong_ns: AtomicU64::new(Self::now_ns()),
            last_ping_ns: AtomicU64::new(0),
            metrics: ClientMetrics::new(),
            cron_state: crate::cron::CronState::new(),
            ack_store,
        });
        (inner, queue)
    }

    /// Nanoseconds on a clock that never goes back. Only differences mean
    /// anything.
    #[inline]
    pub(crate) fn now_ns() -> u64 {
        static START: OnceLock<Instant> = OnceLock::new();
        START.get_or_init(Instant::now).elapsed().as_nanos() as u64
    }

    /// Hand over a frame that must reach the broker. Frames, acks and nacks
    /// leave in the order they were handed over, now or after a reconnect.
    #[inline]
    pub(crate) fn send_control(&self, frame: Bytes) -> Result<(), ClientError> {
        self.outbound
            .send(Outbound::Frame(frame))
            .map_err(|_| ClientError::ChannelClosed)
    }

    /// Reserve the reply to `seq`, before its frame leaves.
    pub(crate) fn expect_reply(&self, seq: u64) -> Result<ReplySlot, ClientError> {
        let slot = self.pending.register(seq)?;
        // A stopped reader has to go on: the reply comes behind the backlog.
        self.backlog.nudge();
        // `close` cancels before it drains, so a slot it missed sees this.
        if self.cancel.is_cancelled() {
            return Err(ClientError::ChannelClosed);
        }
        Ok(slot)
    }

    /// One management round-trip: send `frame`, await the reply to `seq`.
    pub(crate) async fn request(&self, seq: u64, frame: Bytes) -> RequestResult {
        self.request_awaited(self.expect_reply(seq)?, frame).await
    }

    /// [`Inner::request`] whose reply is reserved.
    pub(crate) async fn request_awaited(&self, slot: ReplySlot, frame: Bytes) -> RequestResult {
        self.send_control(frame)?;
        self.metrics
            .manage_requests_sent
            .fetch_add(1, Ordering::Relaxed);
        slot.wait(self.cfg.request_timeout).await
    }

    /// [`Inner::request`] for a body that encodes itself.
    pub(crate) async fn ask<B: ColdBody>(&self, body: &B) -> RequestResult {
        let seq = self.seq_alloc.next();
        self.request(seq, body.encode(seq)).await
    }

    /// Queue one ack. It is only refused by a closed client, and then the
    /// broker delivers the message again.
    #[inline]
    pub(crate) fn ack(&self, cmd: AckCmd) {
        let _ = self.outbound.send(Outbound::Ack(cmd));
    }

    /// Queue one nack. It is only refused by a closed client, and then the
    /// broker requeues the message itself.
    #[inline]
    pub(crate) fn nack(&self, cmd: NackCmd) {
        let _ = self.outbound.send(Outbound::Nack(cmd));
    }

    /// Whether the reader should leave the rest on the socket. See
    /// [`backlog`] for the table.
    pub(crate) fn must_stop_reading(&self, mark: Mark) -> bool {
        match self.pending.len() + self.backlog.awaited() {
            0 => self.backlog.over_half(mark) || !self.subscriptions.any_hungry(mark),
            _ => self.backlog.over_limit(),
        }
    }

    /// Start closing: every caller and every reader learns it now, while the
    /// session still sends what was queued.
    pub(crate) fn close(&self) {
        self.cancel.cancel();
        self.pending.drain_disconnected();
        self.subscriptions.close_all();
    }

    /// The connection is over for good, whoever ended it: nothing more is
    /// accepted either.
    pub(crate) fn shut_down(&self) {
        self.close();
        self.pool.close();
    }
}

/// What the application holds of a client: its clones, its subscriptions, its
/// crons. The background tasks hold `Inner` itself, so this is what tells an
/// abandoned client from one in use: when the last one goes, it closes.
#[derive(Debug)]
pub(crate) struct Held(pub(crate) Arc<Inner>);

impl std::ops::Deref for Held {
    type Target = Arc<Inner>;

    #[inline]
    fn deref(&self) -> &Arc<Inner> {
        &self.0
    }
}

impl Drop for Held {
    fn drop(&mut self) {
        self.0.close();
    }
}

impl std::fmt::Debug for Inner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Inner")
            .field("addr", &self.cfg.addr)
            .finish()
    }
}
