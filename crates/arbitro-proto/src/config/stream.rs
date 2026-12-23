use serde::{Deserialize, Serialize};

/// Stream configuration — cold path, created once.
///
/// Invariants:
///   - `name` is an identifier: `[a-zA-Z0-9_-]`, max 255 bytes.
///   - `filter` is a subject pattern that defines what this stream captures.
///     No two streams may have overlapping filters.
///   - `stream_id` is always `wire_hash_32(name)`, computed server-side.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StreamConfig {
    pub name: Box<[u8]>,
    pub stream_id: u32,
    /// Subject pattern this stream captures. Required.
    /// Example: `"orders.>"` captures all subjects starting with `orders.`.
    pub filter: Box<[u8]>,
    pub max_msgs: u64,
    pub max_bytes: u64,
    /// How old a message may get, in seconds. `0` (default) is no limit.
    ///
    /// An older one is not delivered from that moment on, acked or not, and
    /// its space is freed within seconds. A lower value also counts for the
    /// messages that are already stored.
    pub max_age_secs: u64,
    /// Without effect yet: a message stays on the node that took it.
    pub replicas: u8,
    pub journal_kind: JournalKind,
    pub retention: RetentionPolicy,
    /// Behavior when `max_msgs` / `max_bytes` is reached. Orthogonal to
    /// `retention`: `Old` is the default ring-buffer behavior (drop the
    /// oldest message to make room); `New` rejects the incoming publish
    /// with an error so the producer sees backpressure.
    pub discard: DiscardPolicy,
}

pub struct StreamConfigBuilder {
    name: Box<[u8]>,
    filter: Box<[u8]>,
    max_msgs: u64,
    max_bytes: u64,
    max_age_secs: u64,
    replicas: u8,
    journal_kind: JournalKind,
    retention: RetentionPolicy,
    discard: DiscardPolicy,
}

impl StreamConfig {
    /// Start building. `filter` is the subject pattern this stream captures.
    #[allow(clippy::new_ret_no_self)]
    pub fn new(name: &[u8], filter: &[u8]) -> StreamConfigBuilder {
        StreamConfigBuilder {
            name: Box::from(name),
            filter: Box::from(filter),
            max_msgs: 0,
            max_bytes: 0,
            max_age_secs: 0,
            replicas: 1,
            journal_kind: JournalKind::Memory,
            retention: RetentionPolicy::Limits,
            discard: DiscardPolicy::Old,
        }
    }
}

impl StreamConfigBuilder {
    pub fn max_msgs(mut self, v: u64) -> Self {
        self.max_msgs = v;
        self
    }
    pub fn max_bytes(mut self, v: u64) -> Self {
        self.max_bytes = v;
        self
    }
    pub fn max_age_secs(mut self, v: u64) -> Self {
        self.max_age_secs = v;
        self
    }
    pub fn replicas(mut self, v: u8) -> Self {
        self.replicas = v;
        self
    }
    pub fn journal_kind(mut self, v: JournalKind) -> Self {
        self.journal_kind = v;
        self
    }
    pub fn retention(mut self, v: RetentionPolicy) -> Self {
        self.retention = v;
        self
    }
    pub fn discard(mut self, v: DiscardPolicy) -> Self {
        self.discard = v;
        self
    }

    pub fn build(self) -> StreamConfig {
        let stream_id = wire_hash_32(&self.name);
        StreamConfig {
            name: self.name,
            stream_id,
            filter: self.filter,
            max_msgs: self.max_msgs,
            max_bytes: self.max_bytes,
            max_age_secs: self.max_age_secs,
            replicas: self.replicas,
            journal_kind: self.journal_kind,
            retention: self.retention,
            discard: self.discard,
        }
    }
}

/// What deletes a message besides the limits of its stream (`max_msgs`,
/// `max_bytes`, `max_age_secs`), which always count.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[repr(u8)]
pub enum RetentionPolicy {
    /// Nothing else. Default.
    #[default]
    Limits = 0,
    /// Meant to delete a message once every consumer that wants it has acked
    /// it. Not built yet: the broker keeps it as with `Limits`, and says so in
    /// its log.
    Interest = 1,
    /// An ack deletes the message, whoever sends it.
    WorkQueue = 2,
}

impl RetentionPolicy {
    #[inline(always)]
    pub const fn from_u8(v: u8) -> Option<Self> {
        match v {
            0 => Some(Self::Limits),
            1 => Some(Self::Interest),
            2 => Some(Self::WorkQueue),
            _ => None,
        }
    }
}

/// What happens on publish when `max_msgs` or `max_bytes` is already met.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[repr(u8)]
pub enum DiscardPolicy {
    /// Drop the oldest message to make room — ring-buffer. Default.
    Old = 0,
    /// Reject the incoming publish with an error — producer backpressure.
    New = 1,
}

impl DiscardPolicy {
    #[inline(always)]
    pub const fn from_u8(v: u8) -> Option<Self> {
        match v {
            0 => Some(Self::Old),
            1 => Some(Self::New),
            _ => None,
        }
    }
}

/// Without effect: the broker keeps all its streams the same way, on disk when
/// it has a data directory.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[repr(u8)]
pub enum JournalKind {
    Memory = 0,
    Disk = 1,
    Tolerant = 2,
}

impl JournalKind {
    pub const fn from_u8(v: u8) -> Option<Self> {
        match v {
            0 => Some(Self::Memory),
            1 => Some(Self::Disk),
            2 => Some(Self::Tolerant),
            _ => None,
        }
    }
}

/// Wire-hash → u32. Deterministic, uses `foldhash::fast::FixedState`
/// (constant seed → stable across processes and versions).
pub fn wire_hash_32(data: &[u8]) -> u32 {
    use std::hash::{BuildHasher, Hasher};
    let mut h = foldhash::fast::FixedState::default().build_hasher();
    h.write(data);
    h.finish() as u32
}
