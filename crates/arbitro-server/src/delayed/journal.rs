//! What waits: ordered by when it is due, within limits, and on disk when the
//! broker has one.

use std::collections::{BTreeMap, HashMap};
use std::io;
use std::path::Path;
use std::sync::Arc;

use arbitro_common::foldhash::fast::FixedState;
use arbitro_store::{EntryRef, StoreError};
use tokio::sync::Notify;

use super::log::{DelayedLog, Record};
use crate::config::FsyncPolicy;

pub use arbitro_proto::v2::ingress::pub_delayed_frame::MAX_DELAY_MS;

/// Messages that may wait at once, of all streams.
pub const MAX_PENDING_DELAYED: usize = 500_000;

/// And of one stream, so that it cannot take the room of the others.
pub const MAX_PENDING_DELAYED_PER_STREAM: usize = MAX_PENDING_DELAYED / 4;

/// Memory for the messages that wait.
pub const MAX_PENDING_DELAYED_BYTES: usize = 256 << 20;

/// What one takes besides its subject and payload.
const OVERHEAD: usize = 128;

/// Why a message may not wait.
#[derive(Debug)]
pub enum DelayedAppendError {
    /// Longer than [`MAX_DELAY_MS`].
    DelayTooLarge,
    TooManyPending,
    Io(io::Error),
}

pub(super) struct Waiting {
    deliver_at_ms: u64,
    stream_id: u32,
    flags: u8,
    subject_len: u16,
    /// Subject, then payload.
    bytes: Box<[u8]>,
    pub record: Record,
}

impl Waiting {
    fn new(entry: &EntryRef<'_>, record: Record) -> Self {
        Self {
            deliver_at_ms: entry.deliver_at_ms,
            stream_id: entry.stream_id,
            flags: entry.flags,
            subject_len: entry.subject.len() as u16,
            bytes: [entry.subject, entry.payload].concat().into(),
            record,
        }
    }

    pub fn entry(&self) -> EntryRef<'_> {
        let (subject, payload) = self.bytes.split_at(self.subject_len as usize);
        EntryRef {
            stream_id: self.stream_id,
            subject,
            payload,
            flags: self.flags,
            deliver_at_ms: self.deliver_at_ms,
        }
    }

    pub fn size(&self) -> usize {
        self.bytes.len()
    }

    fn held(&self) -> usize {
        self.size() + OVERHEAD
    }
}

/// The messages that wait for their time.
#[derive(Default)]
pub struct DelayedJournal {
    /// By when they are due, then as they came.
    waiting: BTreeMap<(u64, u64), Waiting>,
    came: u64,
    /// `None` on a broker that keeps everything in memory.
    log: Option<DelayedLog>,
    by_stream: HashMap<u32, usize, FixedState>,
    bytes: usize,
    /// Rung by a message that is due before all the others.
    sooner: Arc<Notify>,
}

impl DelayedJournal {
    /// Go on with what waits in `dir`.
    pub fn open(dir: &Path, fsync: FsyncPolicy) -> io::Result<Self> {
        let mut journal = Self::default();
        let log = DelayedLog::open(dir, fsync, |entry, record| journal.hold(&entry, record))?;
        journal.log = Some(log);
        journal.clean_log();
        Ok(journal)
    }

    pub fn len(&self) -> usize {
        self.waiting.len()
    }

    pub fn is_empty(&self) -> bool {
        self.waiting.is_empty()
    }

    pub fn entries(&self) -> impl Iterator<Item = EntryRef<'_>> {
        self.waiting.values().map(Waiting::entry)
    }

    pub fn sooner(&self) -> Arc<Notify> {
        Arc::clone(&self.sooner)
    }

    pub fn next_due_ms(&self) -> Option<u64> {
        self.waiting.first_key_value().map(|((due_ms, _), _)| *due_ms)
    }

    /// Keep `entry` until its `deliver_at_ms`.
    pub fn append(&mut self, now_ms: u64, entry: &EntryRef<'_>) -> Result<(), DelayedAppendError> {
        if entry.deliver_at_ms.saturating_sub(now_ms) > MAX_DELAY_MS {
            return Err(DelayedAppendError::DelayTooLarge);
        }
        let of_stream = self.by_stream.get(&entry.stream_id).copied().unwrap_or(0);
        let bytes = self.bytes + entry.subject.len() + entry.payload.len() + OVERHEAD;
        if self.waiting.len() >= MAX_PENDING_DELAYED
            || of_stream >= MAX_PENDING_DELAYED_PER_STREAM
            || bytes > MAX_PENDING_DELAYED_BYTES
        {
            return Err(DelayedAppendError::TooManyPending);
        }
        let record = match &mut self.log {
            Some(log) => log.append(entry).map_err(DelayedAppendError::Io)?,
            None => Record::default(),
        };
        self.hold(entry, record);
        if self.next_due_ms() == Some(entry.deliver_at_ms) {
            self.sooner.notify_one();
        }
        Ok(())
    }

    /// Give `store` what is due, in order and at most `budget`, until it
    /// fails. What it took waits no more.
    ///
    /// A message is stored before it is marked done: a broker that dies in
    /// between delivers it twice, never not at all.
    pub fn mature(
        &mut self,
        now_ms: u64,
        budget: usize,
        mut store: impl FnMut(EntryRef<'_>) -> Result<(), StoreError>,
    ) -> Result<(), StoreError> {
        let mut done = Vec::new();
        let mut outcome = Ok(());
        while done.len() < budget {
            let Some(first) = self.waiting.first_entry().filter(|e| e.key().0 <= now_ms) else {
                break;
            };
            match store(first.get().entry()) {
                Ok(()) => {}
                Err(e @ StoreError::Io(_)) => {
                    outcome = Err(e);
                    break;
                }
                // It was checked when it came: the store it was for is gone.
                Err(e) => tracing::error!(error = %e, "a delayed message can never be stored"),
            }
            let message = first.remove();
            self.uncount(&message);
            done.push(message.record);
        }
        self.finish(&done);
        outcome
    }

    /// Drop what `keep` refuses. Returns how many.
    pub fn retain(&mut self, mut keep: impl FnMut(EntryRef<'_>) -> bool) -> usize {
        let gone = self.waiting.extract_if(.., |_, message| !keep(message.entry()));
        let gone: Vec<Waiting> = gone.map(|(_, message)| message).collect();
        for message in &gone {
            self.uncount(message);
        }
        let records: Vec<Record> = gone.iter().map(|message| message.record).collect();
        self.finish(&records);
        gone.len()
    }

    fn hold(&mut self, entry: &EntryRef<'_>, record: Record) {
        let message = Waiting::new(entry, record);
        *self.by_stream.entry(message.stream_id).or_default() += 1;
        self.bytes += message.held();
        self.waiting.insert((message.deliver_at_ms, self.came), message);
        self.came += 1;
    }

    fn uncount(&mut self, message: &Waiting) {
        self.bytes -= message.held();
        if let Some(of_stream) = self.by_stream.get_mut(&message.stream_id) {
            *of_stream -= 1;
            if *of_stream == 0 {
                self.by_stream.remove(&message.stream_id);
            }
        }
    }

    /// These records do not wait any more.
    fn finish(&mut self, records: &[Record]) {
        let Some(log) = self.log.as_mut().filter(|_| !records.is_empty()) else {
            return;
        };
        let written = match self.waiting.is_empty() {
            true => log.clear(),
            false => log.mark_done(records),
        };
        if let Err(e) = written {
            tracing::error!(error = %e, "delayed.log: a restart will deliver messages again");
        }
        self.clean_log();
    }

    fn clean_log(&mut self) {
        let Some(log) = self.log.as_mut().filter(|log| log.needs_cleaning()) else {
            return;
        };
        if let Err(e) = log.rewrite(self.waiting.values_mut().collect()) {
            tracing::warn!(error = %e, "delayed.log keeps what is done");
        }
    }
}
