//! Kernel command vocabulary — post-success mutations the worker sends
//! to the engine after I/O succeeds.
//!
//! Level 1. Depends only on `types`.
//!
//! `Command` is NOT a wire type — it never crosses the network. The wire
//! format is `arbitro-proto` envelopes. `Command` is the single vocabulary
//! `ArbitroEngine::execute` accepts, designed to carry zero-copy references.
//!
//! `Delivered` is emitted once the frame has its slot in the connection's
//! writer, before it leaves: an ack never finds a message the engine does
//! not know to be in flight.

use crate::types::{BindingId, ConnectionId, ConsumerId, StreamId};

/// Entry recording a successful delivery.
#[derive(Debug, Clone, Copy)]
#[repr(C)]
pub struct DeliveredEntry {
    /// Store sequence of the delivered message.
    pub seq: u64,
    /// FNV-1a hash of the subject — for O(1) credit arithmetic on ack.
    pub subject_hash: u32,
    /// Tells two deliveries of one seq apart. The caller's own count.
    pub round: u32,
}
const _: () = assert!(core::mem::size_of::<DeliveredEntry>() == 16);

/// Entry in an ack/nack command. The engine resolves `subject_hash`
/// from the `Pending` found by `seq` — no wire echo needed.
#[derive(Debug, Clone, Copy)]
pub struct AckEntry {
    pub stream_id: StreamId,
    pub seq: u64,
    /// The subscription id the CLIENT chose, echoed back from the delivery.
    /// Untrusted on its own — the ack path pairs it with the connection the
    /// frame arrived on, so an id naming another connection's subscription
    /// misses the index instead of reaching its binding. 0 = not named.
    pub sub_id: u32,
}

/// Reason a `Tombstone` command was emitted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum DropReason {
    /// `timestamp + max_age_ms <= now_ms` at drain time.
    Expired = 0,
    /// Explicit tombstone bit set on the stored entry.
    Tombstoned = 1,
    /// No live subscribers for this subject at drain time.
    NoSubscribers = 2,
}

/// Kernel command — the single vocabulary `ArbitroEngine::execute` accepts.
///
/// All variants borrow from scratch buffers owned by the caller (drainer
/// or inbound translator). The engine neither retains nor reallocates
/// these references.
#[derive(Debug)]
pub enum Command<'a> {
    /// Notify engine that entries were successfully delivered to a binding.
    /// Emitted AFTER `try_send` succeeds in the drain loop.
    Delivered {
        stream_id: StreamId,
        binding_id: BindingId,
        entries: &'a [DeliveredEntry],
    },

    /// Positive acknowledgement from a consumer.
    Ack {
        /// Connection the frame arrived on. Half of the key that turns an
        /// entry's client-authored `sub_id` into a binding.
        conn_id: ConnectionId,
        consumer_id: ConsumerId,
        entries: &'a [AckEntry],
    },

    /// Negative acknowledgement — request redelivery.
    Nack {
        /// See [`Command::Ack`].
        conn_id: ConnectionId,
        consumer_id: ConsumerId,
        entries: &'a [AckEntry],
    },

    /// Store accepted a publish — seq assigned. Engine tracks metrics.
    PublishAccepted {
        stream_id: StreamId,
        seq: u64,
        connection_id: ConnectionId,
        env_seq: u32,
    },

    /// Entry dropped — expired, tombstoned, or no subscribers.
    Tombstone {
        stream_id: StreamId,
        seq: u64,
        reason: DropReason,
    },
}
