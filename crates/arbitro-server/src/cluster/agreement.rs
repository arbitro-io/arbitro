//! The changes of the catalog, as the cluster agrees on them.
//!
//! A change goes through the raft log. Every node carries out what is committed
//! there, in that order and each change once, also the node that was asked for
//! it: its client hears what the change did there.

use std::collections::HashMap;
use std::io::{self, Write};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use arbitro_proto::error::ErrorCode;
use arbitro_raft::{ClientHandle, CommitIndexObserver, LogIndex, PeerId, RaftError, RaftStorage};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use tokio::sync::{oneshot, watch, Notify};

use super::storage::{FileRaftStorage, PAYLOAD_BUF_TOO_SMALL};
use crate::catalog::{self, Change, Outcome};
use crate::persistence::durable_file::replace_file;
use crate::shard::ShardRouter;

/// How long a client waits. Without a majority, or on a node that does not
/// lead, nothing is ever agreed on.
const PATIENCE: Duration = Duration::from_millis(500);

/// How often a node looks for what the others committed.
const LOOK_INTERVAL: Duration = Duration::from_millis(100);

/// To begin with: it grows with the entries.
const READ_BUF_BYTES: usize = 64 * 1024;

#[derive(Serialize, Deserialize)]
struct Entry {
    /// The node that was asked, and which of its requests this is.
    node: u64,
    request: u64,
    change: Change,
}

/// Where clients of this node wait for what they asked for.
pub(crate) struct Agreement {
    client: ClientHandle,
    node: u64,
    requests: AtomicU64,
    waiting: Mutex<HashMap<u64, oneshot::Sender<Outcome>>>,
    committed: Notify,
}

impl Agreement {
    pub(super) fn new(client: ClientHandle, PeerId(node): PeerId) -> Self {
        // Requests of an earlier run may still be in the log.
        let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default();
        Self {
            client,
            node,
            requests: AtomicU64::new(now.as_nanos() as u64),
            waiting: Mutex::default(),
            committed: Notify::new(),
        }
    }

    /// Have the cluster make a change. After an error it may still come.
    pub(crate) async fn change(&self, change: Change) -> Outcome {
        let request = self.requests.fetch_add(1, Ordering::Relaxed);
        let (tell, told) = oneshot::channel();
        self.waiting.lock().insert(request, tell);
        let agreed = tokio::time::timeout(PATIENCE, async {
            self.propose(Entry { node: self.node, request, change }).await?;
            told.await.map_err(|_| "this node is stopping".to_owned())
        });
        let outcome = agreed.await.unwrap_or_else(|_| Err("no majority, or not the leader".into()));
        self.waiting.lock().remove(&request);
        outcome.unwrap_or_else(|why| {
            tracing::warn!(why, "the cluster did not agree on a change");
            Err(ErrorCode::InternalError)
        })
    }

    async fn propose(&self, entry: Entry) -> Result<(), String> {
        let entry = serde_json::to_vec(&entry).map_err(|e| e.to_string())?;
        self.client.write_bytes(entry.into()).await.map_err(|e| e.to_string())?;
        self.committed.notify_one();
        Ok(())
    }

    fn tell(&self, entry: &Entry, outcome: Outcome) {
        if entry.node != self.node {
            return;
        }
        if let Some(waiting) = self.waiting.lock().remove(&entry.request) {
            // Whoever asked may have given up.
            let _ = waiting.send(outcome);
        }
    }
}

/// Up to where of the raft log this node carried everything out. The changes
/// themselves are in its metadata log.
pub(super) struct Position {
    path: PathBuf,
    index: LogIndex,
}

impl Position {
    pub(super) fn open(path: PathBuf) -> io::Result<Self> {
        let index = match std::fs::read(&path) {
            Ok(bytes) => <[u8; 8]>::try_from(bytes).map_err(|_| {
                io::Error::new(io::ErrorKind::InvalidData, format!("{path:?} is broken"))
            })?,
            Err(e) if e.kind() == io::ErrorKind::NotFound => [0; 8],
            Err(e) => return Err(e),
        };
        Ok(Self { path, index: LogIndex(u64::from_le_bytes(index)) })
    }

    /// Everything from here on can be read.
    pub(super) fn can_go_on(&self, storage: &FileRaftStorage) -> Result<(), RaftError> {
        let (last, _) = storage.last_log_position()?;
        let mut buf = vec![0; READ_BUF_BYTES];
        for index in self.index.0 + 1..=last.0 {
            read(storage, LogIndex(index), &mut buf)?;
        }
        Ok(())
    }

    fn advance(&mut self, index: LogIndex) -> io::Result<()> {
        self.index = index;
        replace_file(&self.path, |out| out.write_all(&index.0.to_le_bytes()))
    }
}

/// Carries out what is committed.
pub(super) struct Applier {
    pub(super) storage: Arc<FileRaftStorage>,
    pub(super) commit_index: CommitIndexObserver,
    pub(super) agreement: Arc<Agreement>,
    pub(super) router: ShardRouter,
    pub(super) done: Position,
}

impl Applier {
    pub(super) async fn run(mut self, mut shutdown: watch::Receiver<bool>) {
        let agreement = Arc::clone(&self.agreement);
        let mut look = tokio::time::interval(LOOK_INTERVAL);
        let mut buf = vec![0; READ_BUF_BYTES];
        let mut stuck_at = None;
        loop {
            tokio::select! {
                _ = agreement.committed.notified() => {}
                _ = look.tick() => {}
                _ = shutdown.changed() => return,
            }
            let caught_up = self.catch_up(&mut buf).await;
            let done = Some(self.done.index);
            match caught_up {
                Ok(()) => stuck_at = None,
                // Once: it is tried again ten times a second.
                Err(e) if stuck_at != done => {
                    tracing::error!(error = %e, ?done, "cannot go on with the raft log");
                    stuck_at = done;
                }
                Err(_) => {}
            }
        }
    }

    /// Nothing that is not committed: a new leader may still take it back.
    async fn catch_up(&mut self, buf: &mut Vec<u8>) -> Result<(), RaftError> {
        let (stored, _) = self.storage.last_log_position()?;
        let upto = self.commit_index.get().min(stored);
        while self.done.index < upto {
            let index = LogIndex(self.done.index.0 + 1);
            if let Some(entry) = read(&self.storage, index, buf)? {
                let outcome = catalog::apply(&self.router, &entry.change).await;
                tracing::debug!(index = index.0, ?outcome, "a change of the cluster is made");
                self.agreement.tell(&entry, outcome);
            }
            self.done.advance(index).map_err(|e| RaftError::Storage(e.to_string()))?;
        }
        Ok(())
    }
}

/// `None` for what is no change: raft has entries of its own.
fn read(
    storage: &FileRaftStorage,
    index: LogIndex,
    buf: &mut Vec<u8>,
) -> Result<Option<Entry>, RaftError> {
    loop {
        match storage.entry_at(index, buf) {
            Ok(Some(entry)) => return parse(index, entry.payload.0),
            Ok(None) => return Err(RaftError::Storage(format!("entry {} is gone", index.0))),
            Err(RaftError::Storage(why)) if why == PAYLOAD_BUF_TOO_SMALL => {}
            Err(e) => return Err(e),
        }
        buf.resize(buf.len() * 2, 0);
    }
}

fn parse(LogIndex(index): LogIndex, payload: &[u8]) -> Result<Option<Entry>, RaftError> {
    match serde_json::from_slice(payload) {
        Ok(entry) => Ok(Some(entry)),
        // Leaving it out would leave this node without a stream others have.
        Err(e) if payload.starts_with(b"{") => Err(RaftError::Storage(format!(
            "entry {index} was written by another version of the broker ({e})"
        ))),
        Err(_) => Ok(None),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arbitro_raft::{EntryPayload, LogEntry, Term};

    /// What 0.8 wrote. It has no request, and names in another form.
    const OF_AN_OLDER_BROKER: &[u8] = br#"{"DeleteStream":{"name":"orders"}}"#;

    #[test]
    fn a_log_of_another_version_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let storage = FileRaftStorage::new(dir.path()).unwrap();
        let change = Change::DeleteStream { name: b"orders".to_vec() };
        let ours = serde_json::to_vec(&Entry { node: 1, request: 1, change }).unwrap();
        let mut done = Position::open(dir.path().join("applied")).unwrap();
        for (index, payload) in (1..).zip([&[0xff; 4], ours.as_slice(), OF_AN_OLDER_BROKER]) {
            assert!(done.can_go_on(&storage).is_ok(), "before entry {index}");
            let payload = EntryPayload(payload);
            storage.append_entries(&[LogEntry { term: Term(1), index: LogIndex(index), payload }])
                .unwrap();
        }
        let refused = done.can_go_on(&storage).unwrap_err().to_string();
        assert!(refused.contains("entry 3"), "{refused}");
        done.advance(LogIndex(3)).unwrap();
        assert!(done.can_go_on(&storage).is_ok(), "what is carried out is not read again");
    }
}
