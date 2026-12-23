//! From replaying the command log to serving, and the one file a shard keeps
//! for it: at which seq each stream was created.
//!
//! `stream_lifecycle.bin`: `[stream_id: u32 LE][created_at_seq: u64 LE]` per
//! stream.

use std::io::{self, Write};

use arbitro_engine_v2::types::StreamId;
use arbitro_store::replace_file;
use tokio::sync::oneshot;

use crate::config::FsyncPolicy;
use crate::shard::retention::SWEEP_INTERVAL;
use crate::shard::worker::CommandWorker;

const FILE: &str = "stream_lifecycle.bin";
const RECORD: usize = 4 + 8;

impl CommandWorker {
    pub(super) fn handle_replay_over(&mut self, reply: oneshot::Sender<io::Result<()>>) {
        let loaded = self.load_stream_lifecycle();
        if loaded.is_ok() {
            self.replay_mode = false;
            self.skip_lost_seqs();
            // Trims are not persisted: apply them before anyone subscribes.
            while self.sweep_retention() != SWEEP_INTERVAL {}
            self.outbox.snapshot_due();
            self.tell_drain();
        }
        let _ = reply.send(loaded);
    }

    /// A power cut can take messages and leave what is on record about them. A
    /// seq given out twice would count as acked, or as from before its stream.
    fn skip_lost_seqs(&self) {
        let births = self.stream_retention.values().map(|r| r.created_at_seq);
        let progress = self.names.progress_snapshot();
        let acked = progress.iter().filter(|(consumer, ..)| {
            let stream = self.names.consumer_stream(*consumer);
            stream.is_some_and(|s| self.stream_retention.contains_key(&s))
        });
        let ends = acked.flat_map(|(_, _, slices)| slices.values().map(|done| done.top + 1));
        let next = births.chain(ends).max().unwrap_or(0);
        self.store.lock().skip_to(next);
    }

    /// `false`: it could not be written, and the reason is in the log.
    pub(super) fn save_stream_lifecycle(&self) -> bool {
        let Some(dir) = self.data_path.as_deref().filter(|_| !self.replay_mode) else {
            return true;
        };
        let mut records = Vec::with_capacity(self.stream_retention.len() * RECORD);
        for (stream, r) in &self.stream_retention {
            records.extend_from_slice(&stream.0.to_le_bytes());
            records.extend_from_slice(&r.created_at_seq.to_le_bytes());
        }
        // Renamed into place: half a file would bring deleted streams back.
        let path = dir.join(FILE);
        let written = match self.fsync_policy {
            FsyncPolicy::Every => replace_file(&path, |out| out.write_all(&records)),
            FsyncPolicy::None => {
                let tmp = path.with_extension("bin.tmp");
                std::fs::write(&tmp, &records).and_then(|()| std::fs::rename(&tmp, &path))
            }
        };
        if let Err(e) = &written {
            tracing::error!(error = %e, "failed to save stream_lifecycle sidecar");
        }
        written.is_ok()
    }

    /// After the replay: it tells which streams there are.
    fn load_stream_lifecycle(&mut self) -> io::Result<()> {
        let Some(dir) = &self.data_path else {
            return Ok(());
        };
        let path = dir.join(FILE);
        let bytes = match std::fs::read(&path) {
            Ok(bytes) => bytes,
            // No stream was ever created here.
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
            Err(e) => return Err(e),
        };
        let (records, rest) = bytes.as_chunks::<RECORD>();
        if !rest.is_empty() {
            let damaged = format!("{} is damaged", path.display());
            return Err(io::Error::new(io::ErrorKind::InvalidData, damaged));
        }
        for &[a, b, c, d, ref seq @ ..] in records {
            let stream = StreamId(u32::from_le_bytes([a, b, c, d]));
            if let Some(r) = self.stream_retention.get_mut(&stream) {
                r.created_at_seq = u64::from_le_bytes(*seq);
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::shard::command::{CreateStreamCmd, StreamLimits};
    use crate::shard::worker::tests::test_worker;
    use arbitro_engine_v2::catalog::StreamConfig;

    /// One for each stream made the start take time by the square of them.
    #[test]
    fn a_replay_makes_one_snapshot_and_it_has_every_stream() {
        let (mut w, _events) = test_worker();
        w.replay_mode = true;
        let before = w.snapshot.load();
        for id in 0..3 {
            w.handle_create_stream(CreateStreamCmd {
                config: StreamConfig { id: StreamId(id), name: format!("s{id}").into() },
                limits: StreamLimits::from_wire(0, 0),
                reply: oneshot::channel().0,
            });
            assert!(std::sync::Arc::ptr_eq(&before, &w.snapshot.load()));
        }
        w.handle_replay_over(oneshot::channel().0);
        assert_eq!(w.snapshot.load().match_tables.iter().flatten().count(), 3);
    }
}
