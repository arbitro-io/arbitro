//! Reactive delta events — engine mutations produce typed events for the worker.
//!
//! Level 0 — depends only on `types`.

use smallvec::SmallVec;

use crate::types::{BindingId, ConsumerId, QueueId, StreamId};

/// One message that stopped being in flight: acked, nacked, or held by a
/// binding that was retired. Or a second copy of one that still is. The caller
/// knows which of them it asked for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Released {
    pub binding_id: BindingId,
    pub consumer_id: ConsumerId,
    pub queue_id: QueueId,
    pub subject_hash: u32,
    pub seq: u64,
}

/// Events produced by `execute(Command)` and admin mutations.
#[must_use]
#[derive(Default, Debug)]
pub struct DeltaEvents {
    /// Streams that transitioned from 0 → ≥1 active bindings.
    pub demand_became_available: Vec<StreamId>,
    /// Streams that transitioned from ≥1 → 0 active bindings.
    pub demand_became_idle: Vec<StreamId>,
    /// Bindings that are gone: unsubscribed, replaced, or taken along by a
    /// deleted stream, a deleted consumer or a dead connection.
    pub bindings_retired: Vec<BindingId>,
    /// One row per message the engine really matched: whoever mirrors the
    /// inflight credit gives back exactly this.
    pub released: SmallVec<[Released; 1]>,
    /// Consumers removed by `delete_consumer` or along with their stream.
    /// Their ids are recycled, so everything keyed by one has to go.
    pub consumers_removed: Vec<ConsumerId>,
}

impl DeltaEvents {
    /// Merge another set of events into this one.
    #[inline]
    pub fn merge(&mut self, other: DeltaEvents) {
        self.demand_became_available
            .extend(other.demand_became_available);
        self.demand_became_idle.extend(other.demand_became_idle);
        self.bindings_retired.extend(other.bindings_retired);
        self.released.extend(other.released);
        self.consumers_removed.extend(other.consumers_removed);
    }

    /// True if no events were emitted.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.demand_became_available.is_empty()
            && self.demand_became_idle.is_empty()
            && self.bindings_retired.is_empty()
            && self.released.is_empty()
            && self.consumers_removed.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_is_empty() {
        let e = DeltaEvents::default();
        assert!(e.is_empty());
    }

    #[test]
    fn merge_combines() {
        let mut a = DeltaEvents::default();
        a.demand_became_available.push(StreamId(1));

        let mut b = DeltaEvents::default();
        b.demand_became_idle.push(StreamId(2));
        b.bindings_retired.push(BindingId(3));

        a.merge(b);
        assert!(!a.is_empty());
        assert_eq!(a.demand_became_available.len(), 1);
        assert_eq!(a.demand_became_idle.len(), 1);
        assert_eq!(a.bindings_retired.len(), 1);
    }
}
