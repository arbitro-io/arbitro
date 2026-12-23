//! What the drain sees of the engine: built by the command worker, swapped in
//! as a whole.

use std::collections::HashMap;

use arbitro_engine_v2::catalog::match_table::BINDING_IDX_UNBOUND;
use arbitro_engine_v2::types::StreamId;

use crate::shard::shared::DrainSnapshot;
use crate::shard::worker::{ActiveBinding, CommandWorker, StreamRetention};

impl CommandWorker {
    /// Everything the drain has to know of what happened since the last call.
    pub(super) fn tell_drain(&mut self) {
        // A snapshot copies every stream: one at the end of the replay will do.
        if self.replay_mode {
            return;
        }
        self.outbox.retry();
        if self.outbox.take_snapshot() {
            self.snapshot.store(self.drain_snapshot());
        }
        if self.outbox.take_news() {
            self.gate.release();
        }
    }

    fn drain_snapshot(&self) -> DrainSnapshot {
        let bindings = grouped(&self.bindings);
        let mut match_tables = self.engine.ctx().catalog.clone_match_tables();
        let mut streams_read = vec![false; match_tables.len()];
        let mut indices = HashMap::<_, u32, foldhash::fast::FixedState>::default();
        for (i, b) in bindings.iter().enumerate() {
            indices.insert(b.subscription_id, i as u32);
            if let Some(read) = streams_read.get_mut(b.stream_id.raw() as usize) {
                *read = true;
            }
        }
        let index_of = |id| indices.get(&id).copied().unwrap_or(BINDING_IDX_UNBOUND);
        for (table, read) in match_tables.iter_mut().zip(&streams_read) {
            if let (Some(table), true) = (table, *read) {
                table.stamp_bindings(index_of);
            }
        }
        DrainSnapshot {
            bindings: bindings.into(),
            places: self.ledger.defs(),
            streams_read,
            stream_max_age_ms: self.per_stream(match_tables.len(), |r| r.max_age_ms),
            stream_created_at_seq: self.per_stream(match_tables.len(), |r| r.created_at_seq),
            match_tables,
        }
    }

    fn per_stream(&self, count: usize, of: impl Fn(&StreamRetention) -> u64) -> Vec<u64> {
        let known = |id| self.stream_retention.get(&StreamId(id as u32));
        (0..count).map(|id| known(id).map_or(0, &of)).collect()
    }
}

/// Subscriptions of one consumer on one socket share a wire copy: the same
/// `group_idx` for each such pair.
fn grouped(bindings: &[ActiveBinding]) -> Vec<ActiveBinding> {
    let mut groups = HashMap::<_, u32, foldhash::fast::FixedState>::default();
    let mut bindings = bindings.to_vec();
    for b in &mut bindings {
        let next = groups.len() as u32;
        b.group_idx = *groups.entry((b.connection_id, b.consumer_id)).or_insert(next);
    }
    bindings
}
