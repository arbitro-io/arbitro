//! Writes down how far the consumers got, so that a restarted broker goes on
//! from there instead of delivering everything again.
//!
//! The shards put it in `NameRegistry`. A sweep in the background writes what
//! changed, and a last one runs on shutdown: a shard never waits for the disk.

use std::time::Duration;

use tokio::sync::watch;
use tokio::time::MissedTickBehavior;

use crate::shard::ShardRouter;

/// A7: at most this much is delivered again after a crash.
const SWEEP_INTERVAL: Duration = Duration::from_millis(500);

/// Sweep until the broker stops. The last sweep is not this one's: it comes
/// after the shards put down where everybody was.
pub(crate) async fn keep_saving(router: ShardRouter, mut shutdown: watch::Receiver<bool>) {
    let mut tick = tokio::time::interval(SWEEP_INTERVAL);
    tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            _ = shutdown.changed() => return,
            _ = tick.tick() => save(&router).await,
        }
    }
}

/// Not while the catalog changes: a record that came after the delete of its
/// consumer would count for the next one with its id.
pub(crate) async fn save(router: &ShardRouter) {
    let mut log = router.catalog().lock().await;
    match log.record_progress(router.names()) {
        Ok(records) => tracing::trace!(records, "consumer progress written"),
        Err(e) => tracing::warn!(error = %e, "consumer progress not written, trying again"),
    }
    log.compact_if_long(router.names());
}
