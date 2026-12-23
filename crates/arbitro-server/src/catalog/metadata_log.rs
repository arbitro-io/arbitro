//! What the next start has to know: the catalog, and how far the consumers got.

use std::collections::{BTreeMap, HashMap};
use std::io;
use std::slice::from_ref;

use arbitro_common::{Done, Progress};
use arbitro_engine_v2::types::{ConsumerId, StreamId};

use super::{compaction, records};
use crate::common::NameRegistry;
use crate::persistence::command_log::CommandLog;

/// Progress is written again and again: a consumer at work adds more than a
/// megabyte a day. A shorter log than this is never rewritten.
const COMPACT_FROM: u64 = 4 << 20;

/// The log, and what it says by now.
#[derive(Default)]
pub(crate) struct MetadataLog {
    /// `None` without a `data_dir`: nothing outlives the process. And while
    /// the log is read back: it says all of that already.
    file: Option<CommandLog>,
    /// By id, the record that created it.
    streams: BTreeMap<u32, Vec<u8>>,
    consumers: BTreeMap<u32, Vec<u8>>,
    /// By consumer and generation: ids are recycled.
    progress: HashMap<(ConsumerId, u32), Progress>,
    compact_at: u64,
}

impl MetadataLog {
    /// Go on with `file`, of which everything was read back.
    pub(super) fn attach(&mut self, file: CommandLog, names: &NameRegistry) {
        let snapshot = names.progress_snapshot().into_iter();
        self.progress = snapshot.map(|(id, generation, done)| ((id, generation), done)).collect();
        self.file = Some(file);
        self.compact_at = COMPACT_FROM;
        self.compact_if_long(names);
    }

    pub(super) fn stream(&self, id: StreamId) -> Option<&[u8]> {
        self.streams.get(&id.raw()).map(Vec::as_slice)
    }

    pub(super) fn consumer(&self, id: ConsumerId) -> Option<&[u8]> {
        self.consumers.get(&id.raw()).map(Vec::as_slice)
    }

    pub(super) fn counts(&self) -> (usize, usize) {
        (self.streams.len(), self.consumers.len())
    }

    /// Created, or asked for again with other limits.
    pub(super) fn stream_created(&mut self, id: StreamId, record: Vec<u8>) -> io::Result<()> {
        if self.streams.get(&id.raw()) != Some(&record) {
            self.write(from_ref(&record))?;
            self.streams.insert(id.raw(), record);
        }
        Ok(())
    }

    /// Its consumers go with it.
    pub(super) fn stream_deleted(
        &mut self,
        id: StreamId,
        consumers: &[ConsumerId],
        record: Vec<u8>,
    ) -> io::Result<()> {
        self.write(&[record])?;
        self.streams.remove(&id.raw());
        for consumer in consumers {
            self.consumers.remove(&consumer.raw());
        }
        Ok(())
    }

    pub(super) fn consumer_created(&mut self, id: ConsumerId, record: Vec<u8>) -> io::Result<()> {
        if self.consumers.get(&id.raw()) != Some(&record) {
            self.write(from_ref(&record))?;
            self.consumers.insert(id.raw(), record);
        }
        Ok(())
    }

    pub(super) fn consumer_deleted(&mut self, id: ConsumerId, record: Vec<u8>) -> io::Result<()> {
        self.write(&[record])?;
        self.consumers.remove(&id.raw());
        Ok(())
    }

    /// Write how far everybody got, where that moved. Returns how many records
    /// it took. What fails is written by the next one.
    pub(super) fn record_progress(&mut self, names: &NameRegistry) -> io::Result<usize> {
        let (mut now, mut moved) = (HashMap::new(), Vec::new());
        for (consumer, generation, progress) in names.progress_snapshot() {
            let key = (consumer, generation);
            let nothing = Done::default();
            let written = |slice| self.progress.get(&key).and_then(|p| p.get(slice));
            for (slice, done) in &progress {
                if done.is_past(written(slice).unwrap_or(&nothing)) {
                    records::progress(consumer, slice, done, &mut moved);
                }
            }
            now.insert(key, progress);
        }
        self.write(&moved)?;
        self.progress = now;
        Ok(moved.len())
    }

    fn write(&mut self, commands: &[Vec<u8>]) -> io::Result<()> {
        match &mut self.file {
            Some(file) if !commands.is_empty() => file.append(commands),
            _ => Ok(()),
        }
    }

    /// Drop what does not count any more once there is much of it.
    pub(super) fn compact_if_long(&mut self, names: &NameRegistry) {
        let Some(file) = &mut self.file else {
            return;
        };
        let before = file.size();
        if before < self.compact_at {
            return;
        }
        let rewritten = compaction::commands(names, &self.streams, &self.consumers)
            .map_err(io::Error::other)
            .and_then(|commands| file.rewrite(&commands));
        match rewritten {
            Ok(()) => tracing::info!(before, after = file.size(), "metadata log compacted"),
            Err(e) => tracing::warn!(error = %e, "the metadata log stays as long as it is"),
        }
        self.compact_at = COMPACT_FROM.max(4 * file.size());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arbitro_common::Slice;

    fn consumer(names: &NameRegistry, name: &[u8]) -> ConsumerId {
        let (id, _) = names.get_or_create_consumer(StreamId(0), name);
        names.set_consumer_stream(id, StreamId(0));
        id
    }

    fn everything(done: u64) -> Progress {
        let slice = Slice { filters: Vec::new().into(), origin: 1 };
        [(slice, Done::up_to(done))].into_iter().collect()
    }

    #[test]
    fn only_what_moved_is_written_and_a_recycled_id_starts_over() {
        let (names, mut log) = (NameRegistry::new(), MetadataLog::default());
        let first = consumer(&names, b"first");
        names.set_consumer_progress(first, everything(9));
        assert_eq!(log.record_progress(&names).unwrap(), 1);
        assert_eq!(log.record_progress(&names).unwrap(), 0);

        names.remove_consumer(StreamId(0), b"first");
        assert_eq!(consumer(&names, b"second"), first);
        names.set_consumer_progress(first, everything(3));
        assert_eq!(log.record_progress(&names).unwrap(), 1);
    }
}
