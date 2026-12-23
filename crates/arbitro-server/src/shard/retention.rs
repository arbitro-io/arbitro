//! Retention: dropping what a stream may no longer keep, and giving back the
//! space of everything that was dropped, purged, deleted or acked away.
//!
//! The rules come from two places that already hold them: `StreamRetention`
//! for the age and the birth seq, `NameRegistry` for the quota.

use std::time::Duration;

use arbitro_proto::config::{DiscardPolicy, RetentionPolicy};
use arbitro_store::Keep;

use crate::shard::worker::{CommandWorker, StreamRetention};
use arbitro_engine_v2::types::{ConsumerId, StreamId};

/// Between two sweeps with nothing left to do.
pub(super) const SWEEP_INTERVAL: Duration = Duration::from_secs(5);
/// Before the next round of a sweep that did not finish.
const NEXT_ROUND: Duration = Duration::from_millis(1);
/// Messages of one stream dropped per round.
const ROUND_BUDGET: u64 = 10_000;

impl CommandWorker {
    /// One bounded round over every stream, and when the next one is due.
    /// Bounded because acks wait for it, and publishers for its store lock,
    /// taken anew for each stream.
    pub(in crate::shard) fn sweep_retention(&mut self) -> Duration {
        // Until the replay is over the streams' birth seqs are not known.
        if self.replay_mode {
            return SWEEP_INTERVAL;
        }
        // The clock that stamped the messages, not the system's: a jump of
        // that one would expire them all.
        let now_ms = self.clock.now_ms();
        let mut finished = true;
        let mut dropped = 0;
        for (&stream, retention) in &self.stream_retention {
            let keep = self.keep(stream, retention, now_ms);
            let died = self.store.lock().trim_stream(stream.raw(), &keep, ROUND_BUDGET);
            finished &= died < ROUND_BUDGET;
            dropped += died;
        }
        let freed = self.store.lock().reclaim();
        if dropped + freed > 0 {
            tracing::debug!(dropped, freed, "retention sweep");
        }
        match finished && freed == 0 {
            true => SWEEP_INTERVAL,
            false => NEXT_ROUND,
        }
    }

    pub(in crate::shard) fn sweep_soon(&mut self) {
        self.next_sweep = std::time::Instant::now();
    }

    fn keep(&self, stream: StreamId, retention: &StreamRetention, now_ms: u64) -> Keep {
        let quota = self.names.stream_quota(stream).unwrap_or_default();
        let evicts = quota.discard != DiscardPolicy::New as u8;
        Keep {
            max_msgs: if evicts { quota.max_msgs } else { 0 },
            max_bytes: if evicts { quota.max_bytes } else { 0 },
            min_ts: match retention.max_age_ms {
                0 => 0,
                age => now_ms.saturating_sub(age),
            },
            // What a stream deleted earlier left under the same internal id.
            min_seq: retention.created_at_seq,
        }
    }

    /// A work queue holds what is still to be done: an ack deletes.
    pub(in crate::shard) fn ack_deletes(&self, consumer: ConsumerId) -> bool {
        let stream = self.engine.consumer(consumer).map(|c| c.stream_id);
        stream
            .and_then(|id| self.stream_retention.get(&id))
            .is_some_and(|r| r.policy == RetentionPolicy::WorkQueue)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::shard::worker::tests::test_worker;
    use arbitro_common::name_registry::StreamQuota;
    use arbitro_store::EntryRef;

    const AGED: StreamId = StreamId(1);
    const QUIET: StreamId = StreamId(2);

    fn append(w: &CommandWorker, stream: StreamId, ts: u64, count: usize) {
        let entry = EntryRef {
            stream_id: stream.raw(),
            subject: b"s",
            payload: b"p",
            flags: 0,
            deliver_at_ms: 0,
        };
        w.store.lock().append_batch(&vec![entry; count], ts).unwrap();
    }

    fn held(w: &CommandWorker, stream: StreamId) -> u64 {
        w.store.lock().stream_usage(stream.raw()).messages
    }

    fn sweep_all(w: &mut CommandWorker) -> usize {
        (1..100)
            .find(|_| w.sweep_retention() == SWEEP_INTERVAL)
            .expect("the sweep never finished")
    }

    fn aged() -> StreamRetention {
        StreamRetention {
            max_age_ms: 1_000,
            ..StreamRetention::default()
        }
    }

    /// Nothing newer has to arrive, and a neighbour that keeps everything
    /// does not hold the expired ones back.
    #[test]
    fn a_stream_whose_messages_all_expired_is_emptied() {
        let (mut w, _events) = test_worker();
        w.stream_retention.insert(AGED, aged());
        w.stream_retention.insert(QUIET, StreamRetention::default());
        append(&w, QUIET, 1, 1);
        append(&w, AGED, 1, 25_000);
        append(&w, QUIET, 1, 1);

        assert_eq!(w.sweep_retention(), NEXT_ROUND, "one round is bounded");
        assert_eq!(held(&w, AGED), 15_000);
        assert_eq!(sweep_all(&mut w), 2);
        assert_eq!((held(&w, AGED), held(&w, QUIET)), (0, 2));
    }

    #[test]
    fn a_quota_and_a_birth_seq_are_applied_again_after_a_restart() {
        let (mut w, _events) = test_worker();
        append(&w, QUIET, 1, 10);
        let reborn = StreamRetention {
            created_at_seq: 4,
            ..StreamRetention::default()
        };
        w.stream_retention.insert(QUIET, reborn);
        w.replay_mode = true;
        sweep_all(&mut w);
        assert_eq!(held(&w, QUIET), 10, "not before the replay is over");

        w.replay_mode = false;
        sweep_all(&mut w);
        assert_eq!(held(&w, QUIET), 7);

        let three = |discard: DiscardPolicy| StreamQuota {
            max_msgs: 3,
            max_bytes: 0,
            discard: discard as u8,
        };
        w.names.set_stream_settings(QUIET, 0, 1, three(DiscardPolicy::New));
        sweep_all(&mut w);
        assert_eq!(held(&w, QUIET), 7, "a refusing stream drops nothing");
        w.names.set_stream_settings(QUIET, 0, 1, three(DiscardPolicy::Old));
        sweep_all(&mut w);
        assert_eq!(held(&w, QUIET), 3);
    }
}
