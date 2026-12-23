//! [`Client`]: how it starts and how it ends.
//!
//! Its other methods are where the work is done: `publish`, `consume`,
//! `queue`, `manage`.

use std::sync::Arc;

use crate::ackstore::broker::sync_task;
use crate::ackstore::wal::Wal;
use crate::ackstore::Store;
use crate::config::ClientConfig;
use crate::conn::heartbeat::heartbeat_task;
use crate::conn::session::spawn_connection;
use crate::error::ClientError;
use crate::metrics::{ClientMetrics, ClientMetricsSnapshot};
use crate::state::{Held, Inner};
use crate::transport::frame::{WritePool, CONTROL_LEASES};
use crate::transport::sender::sender_task;

pub use crate::publish::BatchEntry;

/// A connection to a broker. A clone is the same connection.
///
/// It closes with [`Client::close`], or when the last clone, the last
/// [`SubscriptionHandle`](crate::SubscriptionHandle) and the last
/// [`CronHandle`](crate::CronHandle) are gone.
#[derive(Clone)]
pub struct Client {
    pub(crate) inner: Arc<Held>,
}

impl std::fmt::Debug for Client {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Client")
            .field("addr", &self.inner.cfg.addr)
            .finish()
    }
}

impl Client {
    /// Connect to the broker. Returns when it is connected; from then on the
    /// client reconnects by itself.
    ///
    /// With a [`ClientConfig::ack_store`] it opens that one, see
    /// [`Client::subscribe_dedup`].
    pub async fn connect(cfg: ClientConfig) -> Result<Self, ClientError> {
        cfg.check()?;
        let store = match &cfg.ack_store {
            Some(wal) => {
                let opened = Wal::open(wal.clone());
                let refused = |e| ClientError::InvalidConfig(format!("ackstore open: {e}"));
                Some(opened.map_err(refused)? as Arc<dyn Store>)
            }
            None => None,
        };
        Self::start(cfg, store).await
    }

    /// [`Client::connect`] with a [`Store`] of your own, or a
    /// [`MemoryStore`](crate::ackstore::memory::MemoryStore), instead of the
    /// one in the configuration.
    pub async fn connect_with_ackstore(
        cfg: ClientConfig,
        store: Arc<dyn Store>,
    ) -> Result<Self, ClientError> {
        cfg.check()?;
        Self::start(cfg, Some(store)).await
    }

    async fn start(cfg: ClientConfig, store: Option<Arc<dyn Store>>) -> Result<Self, ClientError> {
        if let Some(store) = &store {
            // Before the first delivery is looked up in it.
            store
                .restore()
                .map_err(|e| ClientError::InvalidConfig(format!("ackstore restore: {e}")))?;
        }
        let (pool, consumer) = WritePool::new(cfg.max_write_producers, cfg.write_queue_capacity);
        let [beat, sender]: [_; CONTROL_LEASES] = std::array::from_fn(|_| {
            pool.acquire_control()
                .expect("`check` leaves room for these")
        });
        let (inner, outbound) = Inner::new(cfg, pool, store);

        // For as long as the client lives, across its connections.
        let tasks = &inner.tasks;
        tasks.spawn(heartbeat_task(Arc::clone(&inner), beat));
        tasks.spawn(sender_task(outbound, Arc::clone(&inner), sender));
        if let Some(store) = &inner.ack_store {
            tasks.spawn(sync_task(Arc::clone(store), Arc::clone(&inner)));
        }

        if let Err(e) = spawn_connection(consumer, Arc::clone(&inner)).await {
            // There is no client that could be closed. The store has to let go
            // of its directory, or the next attempt finds it locked.
            inner.shut_down();
            if let Some(store) = &inner.ack_store {
                let _ = store.close();
            }
            return Err(e);
        }
        Ok(Self {
            inner: Arc::new(Held(inner)),
        })
    }

    /// Close the connection. Idempotent, and returns at once.
    ///
    /// Every pending call and every `recv()` ends now. What was already
    /// queued — publishes, acks, nacks — still goes out, for up to a second;
    /// await [`Client::closed`] before leaving the process, or it is cut
    /// short.
    ///
    /// The ackstore is saved and closed before this returns.
    pub fn close(&self) {
        // First, so that the periodic sync does not report a store that is
        // closed already.
        self.inner.close();
        if let Some(store) = &self.inner.ack_store {
            let flushed = store.sync().and_then(|()| store.close());
            if let Err(e) = flushed {
                tracing::error!(error = %e, "ackstore: the last records were not saved");
            }
        }
    }

    /// Wait until the connection is over for good and its queues are flushed:
    /// after [`Client::close`], a refused credential, or the last reconnect
    /// attempt.
    pub async fn closed(&self) {
        self.inner.ended.cancelled().await;
    }

    /// The live counters of this client.
    #[inline]
    pub fn metrics(&self) -> &ClientMetrics {
        &self.inner.metrics
    }

    /// All counters as they are now.
    #[inline]
    pub fn metrics_snapshot(&self) -> ClientMetricsSnapshot {
        self.inner.metrics.snapshot()
    }
}
