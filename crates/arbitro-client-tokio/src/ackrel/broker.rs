//! What the broker says about a consumer's acks: its authoritative cursor
//! after a (re)connect, and the confirmation of each deferred batch.

use std::sync::atomic::{AtomicU64, Ordering};

use bytes::Bytes;
use tracing::warn;
use zerocopy::FromBytes;

use arbitro_proto::v2::egress::ack_state::{AckBatchRespFrame, AckStateRepFrame};
use arbitro_proto::v2::ingress::ack_state::ACK_STATUS_OK;

use crate::state::Inner;
use crate::transport::encode::encode_ack_batch_v2;
use crate::transport::frame::WriteFrame;

/// `AckStateRep`: the broker's authoritative cursor/retention snapshot for
/// one consumer, sent in response to `AckStateReq` (reconnect replay).
///
/// A generation mismatch means our local hot/cold state is stale relative
/// to the broker (e.g. consumer was recreated) — wipe it wholesale rather
/// than try to reconcile entry-by-entry. Otherwise, trim the deferred set
/// to the broker's confirmed/retained range and flush what survives.
pub(crate) fn on_ack_state(inner: &Inner, frame: &Bytes) {
    // A truncated one says nothing: the next reconnect asks again.
    let Ok((rep, _)) = AckStateRepFrame::ref_from_prefix(frame) else {
        return;
    };
    let consumer_id = rep.body.consumer_id.get();
    let generation = rep.body.generation.get();
    let cursor = rep.body.cursor.get();
    let low_seq = rep.body.low_seq.get();
    let high_seq = rep.body.high_seq.get();
    let status = rep.body.status.get();

    // ── Durable dedup: on-connect WAL purge (cold path) ────────────────
    //
    // The broker's cursor is authoritative for the consumer currently
    // registered under this id: it never (re)delivers seqs <= cursor to
    // it, so dropping them from the WAL live set can never cause a
    // duplicate execution. This runs BEFORE (and independent of) the
    // ackrel generation check below: the WAL slot is keyed by durable
    // `(stream, consumer)` names, and a fresh process (in-memory ackrel
    // generation 0, broker generation possibly bumped by consumer-id
    // recycling) must still purge entries recorded by a previous, dead
    // session — that reconnect purge is the whole point of the
    // on-(re)connect `AckStateReq`.
    //
    // Deliberate conservatism: the purge only runs when the broker
    // vouches for the cursor (`status == OK`). On any other status —
    // notably `ACK_STATUS_CONSUMER_UNKNOWN` (consumer deleted, or broker
    // restarted without it) — we purge NOTHING, even though the entries
    // are probably useless: a recreated same-name consumer will answer a
    // later request with `OK` and its own cursor, and stale high-seq
    // entries are left to the store TTL. A wrongly kept entry costs a
    // little disk; a wrongly dropped one costs a duplicate execution of
    // real work.
    if status == ACK_STATUS_OK {
        if let Some(slot) = inner.subscriptions.dedup_of(consumer_id) {
            if let Err(e) = slot.confirm_up_to(cursor) {
                inner
                    .metrics
                    .ackstore_errors
                    .fetch_add(1, Ordering::Relaxed);
                tracing::warn!(consumer_id, error = %e, "ackstore: confirm_up_to failed");
            }
        }
    }

    if generation != inner.ackrel.generation_of(consumer_id) {
        // `ensure` on a new generation replaces the slot wholesale — the
        // purge invariant for a session/consumer change.
        inner.ackrel.ensure(consumer_id, generation);
        return;
    }

    inner.ackrel.purge_up_to(consumer_id, cursor);
    // Below the broker's retention floor — will never be confirmable.
    inner
        .ackrel
        .purge_up_to(consumer_id, low_seq.saturating_sub(1));

    let pending = inner.ackrel.drain_ascending(consumer_id, usize::MAX);
    if let Some(&max_seq) = pending.last() {
        if max_seq > high_seq {
            inner
                .metrics
                .suspicious_seq_over_high
                .fetch_add(1, Ordering::Relaxed);
            warn_rate_limited(consumer_id, max_seq, high_seq);
        }
    }
    for chunk in pending.chunks(1000) {
        let seq = inner.seq_alloc.next();
        let out = WriteFrame::Mono(encode_ack_batch_v2(seq, consumer_id, generation, 0, chunk));
        // Only a closed client refuses it; the seqs stay in the hot set.
        let _ = inner.send_control(out);
    }
}

/// `AckBatchResp`: broker confirms cumulative ack up to `new_cursor` for one
/// consumer — purge the confirmed range from the hot ack tier and (when a
/// durable ackstore is configured) drop the confirmed seqs from its live set.
/// `still_pending` is informational only for now.
pub(crate) fn on_ack_batch(inner: &Inner, frame: &Bytes) {
    // A truncated one confirms nothing: the sweep sends the batch again.
    let Ok((rep, _)) = AckBatchRespFrame::ref_from_prefix(frame) else {
        return;
    };
    let consumer_id = rep.body.consumer_id.get();
    let new_cursor = rep.body.new_cursor.get();

    let purged = inner.ackrel.purge_up_to(consumer_id, new_cursor);
    inner
        .metrics
        .acks_confirmed
        .fetch_add(purged as u64, Ordering::Relaxed);

    // Durable dedup cleanup: the broker confirmed cumulative ack up to
    // `new_cursor`, so those seqs are safe to drop from the WAL live set.
    if let Some(slot) = inner.subscriptions.dedup_of(consumer_id) {
        if let Err(e) = slot.confirm_up_to(new_cursor) {
            inner
                .metrics
                .ackstore_errors
                .fetch_add(1, Ordering::Relaxed);
            tracing::warn!(consumer_id, error = %e, "ackstore: confirm_up_to failed");
        }
    }
}

/// Rate-limits the "deferred ack above broker high-water mark" warning to
/// at most once per 5s across all consumers — this fires on a protocol
/// anomaly, not per-message, but is still on the reader hot path.
static LAST_SUSPICIOUS_WARN_NS: AtomicU64 = AtomicU64::new(0);
const SUSPICIOUS_WARN_INTERVAL_NS: u64 = 5_000_000_000;

fn warn_rate_limited(consumer_id: u32, seq: u64, high_seq: u64) {
    let now = Inner::now_ns();
    let last = LAST_SUSPICIOUS_WARN_NS.load(Ordering::Relaxed);
    if now.saturating_sub(last) < SUSPICIOUS_WARN_INTERVAL_NS {
        return;
    }
    if LAST_SUSPICIOUS_WARN_NS
        .compare_exchange(last, now, Ordering::Relaxed, Ordering::Relaxed)
        .is_ok()
    {
        warn!(
            consumer_id,
            seq, high_seq, "deferred ack seq above broker high-water mark"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::ClientConfig;
    use crate::state::subscriptions::Registration;
    use crate::transport::frame::{WritePool, WRITE_QUEUE_CAP};
    use std::sync::Arc;

    /// Set up an `Inner` with a memory ackstore, one slotted subscription
    /// for `cid`, and the given pre-recorded seqs (simulating entries left
    /// by a dead session that was never confirmed).
    fn make_purge_fixture(
        cid: u32,
        seqs: &[u64],
    ) -> (Arc<Inner>, Arc<dyn crate::ackstore::SlotRef>) {
        let store: Arc<dyn crate::ackstore::Store> =
            Arc::new(crate::ackstore::memory::MemoryStore::new(0));
        let slot = store.slot("s", "c").unwrap();
        for &s in seqs {
            slot.record(s).unwrap();
        }
        let (pool, _consumer) = WritePool::new(8, WRITE_QUEUE_CAP);
        let (inner, _) = Inner::new(ClientConfig::default(), pool, Some(store));
        let _rx = inner
            .subscriptions
            .register(Registration {
                consumer_id: cid,
                stream_id: 1,
                fanout: false,
                dedup: Some(slot.clone()),
                sub_id: cid,
                filter: b"",
                frame: Bytes::new(),
                opened_by: 0,
            });
        (inner, slot)
    }

    fn ack_state_rep_bytes(
        cid: u32,
        generation: u32,
        cursor: u64,
        low_seq: u64,
        high_seq: u64,
        status: u32,
    ) -> Bytes {
        let f = AckStateRepFrame::new(1, cid, generation, cursor, low_seq, high_seq, status);
        Bytes::copy_from_slice(zerocopy::IntoBytes::as_bytes(&f))
    }

    /// The on-connect purge must run even when the broker's generation does
    /// not match the local (fresh-process) ackrel generation: the WAL slot is
    /// keyed by durable names, so entries recorded by a dead session are
    /// dropped up to the broker's cursor while entries above it survive.
    #[test]
    fn ack_state_rep_purges_ackstore_despite_generation_mismatch() {
        let (inner, slot) = make_purge_fixture(3, &[5, 10, 15, 10_000]);

        // Broker generation 7 vs local ackrel generation 0 → mismatch.
        let frame = ack_state_rep_bytes(3, 7, 15, 1, 20, 0 /* ACK_STATUS_OK */);
        on_ack_state(&inner, &frame);

        let info = slot.info();
        assert_eq!(info.live, 1, "entries <= cursor(15) must be dropped");
        assert_eq!(info.min_seq, 10_000, "entries above the cursor must survive");
        assert!(!slot.seen(5) && !slot.seen(10) && !slot.seen(15));
        assert!(slot.seen(10_000));
    }

    /// When the broker does NOT vouch for the cursor (status != OK, e.g. the
    /// consumer no longer exists), nothing may be purged — even if the frame
    /// carries a non-zero cursor. Conservative by design: a wrongly kept
    /// entry costs disk, a wrongly dropped one costs a duplicate execution.
    #[test]
    fn ack_state_rep_non_ok_status_purges_nothing() {
        let (inner, slot) = make_purge_fixture(4, &[5, 10, 15, 10_000]);

        // Adversarial frame: CONSUMER_UNKNOWN but cursor = 10_000.
        let frame = ack_state_rep_bytes(
            4, 0, 10_000, 0, 0, 3, /* ACK_STATUS_CONSUMER_UNKNOWN */
        );
        on_ack_state(&inner, &frame);

        let info = slot.info();
        assert_eq!(info.live, 4, "no entry may be dropped without an OK status");
        assert!(slot.seen(5) && slot.seen(10) && slot.seen(15) && slot.seen(10_000));
    }

    /// Matching generation (steady-state reconnect) also purges — the
    /// original primary-path behavior must be preserved.
    #[test]
    fn ack_state_rep_matching_generation_still_purges() {
        let (inner, slot) = make_purge_fixture(5, &[1, 2, 3, 400]);

        // ackrel generation for an untouched consumer is 0; broker also 0.
        let frame = ack_state_rep_bytes(5, 0, 3, 1, 400, 0);
        on_ack_state(&inner, &frame);

        let info = slot.info();
        assert_eq!(info.live, 1);
        assert_eq!(info.min_seq, 400);
    }
}
