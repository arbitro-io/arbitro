//! Store trait — the contract all journal backends must follow.
//!
//! Sync only. No tokio, no async. If a backend needs async I/O,
//! the server wraps it in spawn_blocking.

pub use crate::stream_usage::StreamUsage;

/// Entry flag bits — stored as `flags: u8` on every Entry.
pub mod flags {
    /// Entry has been tombstoned (logically deleted, kept for drain-time skip).
    pub const TOMBSTONE: u8 = 0b0000_0001;
    /// Payload is prefixed with `[reply_len:u16 LE][reply_to bytes]`.
    /// Used by request/reply (PubWithReply). Drain extracts the prefix
    /// and passes `reply_to` through the delivery wire frame.
    pub const HAS_REPLY_TO: u8 = 0b0000_1000;
    /// Payload uses the extended tail layout:
    ///   `[payload_len:u32 LE][user_payload][headers_len:u32 LE][count:u16 LE][entries…]`
    /// When `headers_len == 0` there are no entries (just the 4-byte zero).
    /// `msg_id` is stored as a header with key `"msg-id"` — no separate field.
    /// Records WITHOUT this flag use the legacy layout: payload = raw bytes.
    pub const HAS_HEADERS: u8 = 0b0001_0000;
}

/// A single stored message view.
/// Borrows data from the store arena — zero allocations.
///
/// `stream_id` is embedded because a shard has ONE store for all its streams:
/// whoever walks it picks what is for whom.
#[derive(Debug, Clone, Copy)]
pub struct Entry<'a> {
    pub seq: u64,
    pub stream_id: u32,
    pub timestamp: u64,
    pub subject: &'a [u8],
    pub payload: &'a [u8],
    pub flags: u8,
}

/// Message reference for appending — borrows data, no allocation.
#[derive(Debug, Clone, Copy)]
pub struct EntryRef<'a> {
    pub stream_id: u32,
    pub subject: &'a [u8],
    pub payload: &'a [u8],
    pub flags: u8,
    /// Millisecond-epoch timestamp at which this entry should be delivered.
    /// `0` means immediate (default — no delay). A non-zero value signals
    /// the server to park the entry in the delayed journal until maturation.
    pub deliver_at_ms: u64,
}

/// Store stats.
#[derive(Debug, Clone, Copy, Default)]
pub struct StoreInfo {
    pub messages: u64,
    pub bytes: u64,
    pub first_seq: u64,
    pub last_seq: u64,
}

/// Store errors.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StoreError {
    /// Stream has reached max_msgs, max_bytes, or max_age limits.
    Full,
    /// Sequence not found.
    NotFound,
    /// Underlying I/O operation failed.
    Io(std::io::ErrorKind),
    /// Entry (header + subject + payload + CRC) exceeds the segment capacity,
    /// so it could never fit even in a freshly rotated segment.
    EntryTooLarge,
    /// Subject length exceeds `u16::MAX`, the on-disk header field width.
    InvalidSubjectLength,
}

impl From<std::io::Error> for StoreError {
    fn from(e: std::io::Error) -> Self {
        StoreError::Io(e.kind())
    }
}

impl std::fmt::Display for StoreError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            StoreError::Full => write!(f, "store is full"),
            StoreError::NotFound => write!(f, "sequence not found"),
            StoreError::Io(kind) => write!(f, "I/O error: {kind}"),
            StoreError::EntryTooLarge => write!(f, "entry exceeds segment capacity"),
            StoreError::InvalidSubjectLength => write!(f, "subject length exceeds u16::MAX"),
        }
    }
}

impl std::error::Error for StoreError {}

/// Fsync/msync durability policy for `TolerantStore` writes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum FsyncPolicy {
    /// Never flush on append; rely on the OS page cache. A segment is flushed
    /// once it is full, and on shutdown.
    #[default]
    None,
    /// Flush after every append, or once for a batch.
    EveryWrite,
    /// Flush once `N` messages are not flushed, at the end of a batch.
    EveryNWrites(u32),
}

/// What one stream may keep. Zero means no limit.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Keep {
    pub max_msgs: u64,
    pub max_bytes: u64,
    /// Oldest timestamp still kept. A message without one is kept.
    pub min_ts: u64,
    /// Oldest seq still kept.
    pub min_seq: u64,
}

impl Keep {
    /// Whether a stream with this usage may keep its oldest message.
    #[inline]
    pub(crate) fn holds(&self, usage: StreamUsage, oldest_seq: u64, oldest_ts: u64) -> bool {
        (self.max_msgs == 0 || usage.messages <= self.max_msgs)
            && (self.max_bytes == 0 || usage.bytes <= self.max_bytes)
            && (oldest_ts == 0 || oldest_ts >= self.min_ts)
            && oldest_seq >= self.min_seq
    }
}

/// The journal contract. All backends implement this.
///
/// `&mut self` for writes, `&self` for reads.
/// Single-threaded access guaranteed by the engine (one lock per shard).
pub trait Store: Send + Sync {
    // ── Lifecycle ────────────────────────────────────────────────────

    /// Initialize the store — open files, create dirs, recover state.
    /// Called once before any reads/writes. Default: no-op.
    fn init(&mut self) -> Result<(), StoreError> {
        Ok(())
    }

    /// Graceful shutdown — flush buffers, sync to disk, close handles.
    /// Called once on engine shutdown. Default: no-op.
    fn shutdown(&mut self) -> Result<(), StoreError> {
        Ok(())
    }

    // ── Hot path ────────────────────────────────────────────────────

    /// Refuse what this store could never hold, however empty it is.
    fn check(&self, entry: &EntryRef<'_>) -> Result<(), StoreError>;

    /// Append a single message. Returns the assigned sequence.
    fn append(&mut self, entry: EntryRef<'_>, timestamp: u64) -> Result<u64, StoreError>;

    /// Append a batch of messages, all or none. Returns the first assigned
    /// sequence; all entries get consecutive ones.
    fn append_batch(&mut self, entries: &[EntryRef<'_>], timestamp: u64)
        -> Result<u64, StoreError>;

    /// Read a single entry by sequence.
    /// Deprecated: users should prefer get() or for_each() for better performance.
    fn read(&self, seq: u64) -> Result<Option<Entry<'_>>, StoreError>;

    /// Read a range [start, end) of entries.
    /// Deprecated: users should prefer get() or for_each() for better performance.
    fn read_range(&self, start: u64, end: u64) -> Result<Vec<Entry<'_>>, StoreError>;

    /// Zero-alloc: calls `f` with a borrowed entry at `seq`.
    /// Returns `Ok(true)` if found, `Ok(false)` if not found.
    fn get(&self, seq: u64, f: &mut dyn FnMut(&Entry<'_>)) -> Result<bool, StoreError>;

    /// Zero-alloc: calls `f` for each entry in `[start..end)`.
    /// Borrows directly from internal storage — no cloning.
    /// Seqs may skip: `reclaim` forgets dead messages.
    fn for_each(
        &self,
        start: u64,
        end: u64,
        f: &mut dyn FnMut(&Entry<'_>),
    ) -> Result<(), StoreError>;

    /// The first stored seq at or past `seq`: a walk that starts there does
    /// not step over what `reclaim` forgot.
    fn seek(&self, seq: u64) -> Option<u64>;

    // ── Management ──────────────────────────────────────────────────
    //
    // A shard holds every stream routed to it, so everything here except
    // `purge` names the stream or the message it touches.

    /// Delete all messages of every stream. Returns the live ones deleted.
    fn purge(&mut self) -> u64;

    /// Delete the messages of `stream_id` whose subject matches `subject`; an
    /// EMPTY `subject` means every message. Returns the deleted count.
    fn drain(&mut self, stream_id: u32, subject: &[u8]) -> u64;

    /// Tombstone the entries at `seqs`; ascending order is cheapest. The drain
    /// skips tombstoned entries — no redelivery. Returns how many died: an
    /// unknown or already dead seq does not count.
    fn tombstone(&mut self, seqs: &[u64]) -> u64;

    /// Tombstone a single entry. `false` if not found or already tombstoned.
    fn tombstone_at(&mut self, seq: u64) -> bool {
        self.tombstone(&[seq]) == 1
    }

    /// Tombstone all entries belonging to `stream_id`. Returns the number of
    /// entries tombstoned.
    fn tombstone_stream(&mut self, stream_id: u32) -> u64 {
        self.drain(stream_id, b"")
    }

    /// Tombstone the stream's oldest messages until the rest fits `keep`, at
    /// most `budget` in one call. Returns how many. Cheap enough for the
    /// publish path, so not persisted: after a restart the same rule has to
    /// be applied again.
    fn trim_stream(&mut self, stream_id: u32, keep: &Keep, budget: u64) -> u64;

    /// Free what tombstones left behind, a bounded amount per call. Returns
    /// how many messages were forgotten: call again until it is 0. What is
    /// still being written out is left for a later call.
    fn reclaim(&mut self) -> u64;

    /// Give out no seq below `seq` from now on.
    fn skip_to(&mut self, seq: u64);

    /// Current stats. Messages and bytes count what is live.
    fn info(&self) -> StoreInfo;

    /// One stream's live (non-tombstoned) messages and bytes. O(1): what a
    /// per-stream quota is checked against on every publish.
    fn stream_usage(&self, stream_id: u32) -> StreamUsage;
}
