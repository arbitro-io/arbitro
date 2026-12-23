//! From the journal into the stream.

use std::io;
use std::path::Path;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use arbitro_engine_v2::types::StreamId;
use tokio::sync::watch;

use super::journal::DelayedJournal;
use crate::config::Config;
use crate::shard::idempotency::{idempotency_for_stream, idempotency_hash, stored_msg_id};
use crate::shard::router::ShardRouter;

/// Messages stored before the publishers get the journal again.
const ROUND: usize = 256;

/// How long to wait when the disk refuses a message.
const RETRY: Duration = Duration::from_secs(1);

/// The timer does not see the system clock being set, nor the machine sleep.
const MAX_WAIT: Duration = Duration::from_secs(10);

/// Take up what waited when the broker stopped. After the streams are back,
/// before anyone connects.
pub fn restore(router: &ShardRouter, config: &Config) -> io::Result<()> {
    let Some(dir) = config.data_dir.as_deref() else {
        return Ok(());
    };
    let mut journal = DelayedJournal::open(Path::new(dir), config.fsync_policy)?;
    let names = router.names();
    let orphans = journal.retain(|entry| names.stream_wire(StreamId(entry.stream_id)).is_some());
    if orphans > 0 {
        tracing::warn!(orphans, "dropped delayed messages of streams that are gone");
    }
    if !journal.is_empty() {
        tracing::info!(waiting = journal.len(), "delayed messages recovered");
    }
    remember_ids(router, &journal);
    *router.delayed().lock() = journal;
    Ok(())
}

/// A message that waits holds its msg_id. When it was published is not on
/// record: a whole window from now is never too short.
fn remember_ids(router: &ShardRouter, journal: &DelayedJournal) {
    for entry in journal.entries() {
        let stream = StreamId(entry.stream_id);
        let window_ms = router.names().stream_idempotency_window_ms(stream);
        let Some(id) = stored_msg_id(entry.flags, entry.payload).filter(|_| window_ms > 0) else {
            continue;
        };
        let tracker = idempotency_for_stream(router.idempotency_for(stream), stream);
        let mut tracker = tracker.lock();
        tracker.advance_to(router.now_ms());
        tracker.record(stream, idempotency_hash(id), id, window_ms);
    }
}

/// Store every message when it is due, until the broker stops.
pub async fn run(router: ShardRouter, mut shutdown: watch::Receiver<bool>) {
    let sooner = router.delayed().lock().sooner();
    loop {
        let wait = store_due(&router);
        tokio::select! {
            biased;
            _ = shutdown.changed() => return,
            _ = sooner.notified() => {}
            _ = tokio::time::sleep(wait) => {}
        }
    }
}

/// One round. Returns how long until the next one has something to do.
fn store_due(router: &ShardRouter) -> Duration {
    let now_ms = since_epoch().as_millis() as u64;
    // Held while storing: whoever deletes a stream waits for its messages.
    let mut journal = router.delayed().lock();
    let stored = journal.mature(now_ms, ROUND, |entry| {
        router.append_accepted(StreamId(entry.stream_id), entry).map(drop)
    });
    if let Err(e) = stored {
        tracing::error!(error = %e, waiting = journal.len(), "cannot store a delayed message yet");
        return RETRY;
    }
    let next = journal.next_due_ms().map(|due_ms| due_ms.saturating_sub(now_ms));
    next.map_or(MAX_WAIT, |ms| Duration::from_millis(ms).min(MAX_WAIT))
}

/// Now, rounded up: a delay counted from here ends late, never early. The
/// broker's cached clock will not do, it runs behind.
pub fn stamp_now_ms() -> u64 {
    since_epoch().as_nanos().div_ceil(1_000_000) as u64
}

fn since_epoch() -> Duration {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default()
}
