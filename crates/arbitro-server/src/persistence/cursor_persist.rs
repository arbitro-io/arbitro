//! Writes down how far the consumers got, so that a restarted broker goes on
//! from there instead of delivering everything again.
//!
//! The shards put it in `NameRegistry`. A sweep in the background appends what
//! changed to the command log, and a last one runs on shutdown: a shard never
//! waits for the disk. `recovery.rs` reads it back.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use arbitro_common::{Progress, Slice};
use arbitro_engine_v2::types::ConsumerId;
use arbitro_proto::metadata::{build_consumer_progress, build_cursor_update};
use tokio::sync::watch;
use tokio::time::MissedTickBehavior;

use crate::common::NameRegistry;
use crate::persistence::command_log::SharedCommandLog;

/// A7: at most this much is delivered again after a crash.
const SWEEP_INTERVAL: Duration = Duration::from_millis(500);

/// Knows what the log already says.
#[derive(Default)]
pub struct CursorPersister {
    /// By consumer and generation: ids are recycled.
    written: HashMap<(ConsumerId, u32), Progress>,
}

impl CursorPersister {
    pub fn new() -> Self {
        Self::default()
    }

    /// Sweep until the broker stops. Returns itself, for the last sweep: that
    /// one is after the shards put down where everybody was.
    pub(crate) async fn run(
        mut self,
        names: Arc<NameRegistry>,
        log: SharedCommandLog,
        mut shutdown: watch::Receiver<bool>,
    ) -> Self {
        let mut tick = tokio::time::interval(SWEEP_INTERVAL);
        tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                _ = shutdown.changed() => return self,
                _ = tick.tick() => self.persist_changed(&names, &log),
            };
        }
    }

    /// Append a record for everything that moved since the last call. Returns
    /// how many were written.
    pub fn persist_changed(&mut self, names: &NameRegistry, log: &SharedCommandLog) -> u32 {
        let mut count = 0;
        let mut before = std::mem::take(&mut self.written);
        for (consumer, generation, mut progress) in names.progress_snapshot() {
            let known = before.remove(&(consumer, generation)).unwrap_or_default();
            // Asked with the log at hand: a record that came after the delete
            // of its consumer would count for the next one with its id.
            let alive = || names.is_consumer_current(consumer, generation);
            for (slice, done) in &mut progress {
                let last = known.get(slice).copied().unwrap_or(0);
                if *done <= last {
                    continue;
                }
                match log.record_if(&record(consumer, slice, *done), alive) {
                    Ok(recorded) => count += u32::from(recorded),
                    Err(e) => {
                        // The next sweep tries again. Until then a restart
                        // would only deliver more than once.
                        tracing::warn!(?consumer, error = %e, "consumer progress not written");
                        *done = last;
                    }
                }
            }
            self.written.insert((consumer, generation), progress);
        }
        count
    }
}

fn record(consumer: ConsumerId, slice: &Slice, done: u64) -> Vec<u8> {
    // The record older brokers know says exactly this much.
    if slice.filters.is_empty() && slice.origin == 1 {
        return build_cursor_update(consumer.0, done);
    }
    build_consumer_progress(consumer.0, slice.origin, done, &slice.filters)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::persistence::command_log::CommandLog;
    use arbitro_engine_v2::types::StreamId;

    fn everything(done: u64) -> Progress {
        let slice = Slice {
            filters: Vec::new().into(),
            origin: 1,
        };
        [(slice, done)].into_iter().collect()
    }

    fn consumer(names: &NameRegistry, stream: StreamId, name: &[u8]) -> ConsumerId {
        let (id, _) = names.get_or_create_consumer(stream, name);
        names.set_consumer_stream(id, stream);
        id
    }

    #[test]
    fn only_what_moved_is_written_and_a_recycled_id_starts_over() {
        let dir = std::env::temp_dir().join(format!("arbitro-progress-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let log = SharedCommandLog::new(CommandLog::open(dir.join("commands.log")).unwrap());
        let names = NameRegistry::new();
        let (stream, _) = names.get_or_create_stream(7);
        let id = consumer(&names, stream, b"first");
        let mut persister = CursorPersister::new();

        names.set_consumer_progress(id, everything(9));
        assert_eq!(persister.persist_changed(&names, &log), 1);
        assert_eq!(persister.persist_changed(&names, &log), 0);

        names.remove_consumer(stream, b"first");
        assert_eq!(consumer(&names, stream, b"second"), id);
        names.set_consumer_progress(id, everything(3));
        assert_eq!(persister.persist_changed(&names, &log), 1);
        let _ = std::fs::remove_dir_all(dir);
    }
}
