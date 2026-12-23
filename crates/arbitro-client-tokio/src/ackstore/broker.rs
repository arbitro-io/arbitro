//! What ties a store to the connection: it is saved every so often, and the
//! broker's cursor says what it can forget.

use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use tracing::warn;
use zerocopy::FromBytes;

use arbitro_proto::v2::egress::ack_state::AckStateRepFrame;
use arbitro_proto::v2::ingress::ack_state::ACK_STATUS_OK;

use super::Store;
use crate::state::Inner;
use crate::transport::encode::encode_ack_state_req_v2;

/// A crash loses at most what was acked in this time.
const SYNC_EVERY: Duration = Duration::from_millis(100);
/// While the store remembers anything, the broker is asked what it can forget.
const ASK_EVERY: Duration = Duration::from_secs(1);

pub(crate) async fn sync_task(store: Arc<dyn Store>, inner: Arc<Inner>) {
    let mut tick = tokio::time::interval(SYNC_EVERY);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut asked = Instant::now();
    loop {
        tokio::select! {
            biased;
            // `Client::close` saves the rest.
            () = inner.cancel.cancelled() => return,
            _ = tick.tick() => {}
        }
        let (store, due) = (Arc::clone(&store), asked.elapsed() >= ASK_EVERY);
        let saved = tokio::task::spawn_blocking(move || {
            store.sync().map(|()| due && store.metrics().live_entries > 0)
        });
        match saved.await {
            Ok(Ok(true)) => {
                asked = Instant::now();
                ask_for_cursors(&inner);
            }
            Ok(Err(e)) if !inner.cancel.is_cancelled() => {
                inner.metrics.ackstore_errors.fetch_add(1, Ordering::Relaxed);
                warn!(error = %e, "ackstore: periodic sync failed");
            }
            _ => {}
        }
    }
}

fn ask_for_cursors(inner: &Inner) {
    // A new session asks by itself, and until then these would pile up.
    if inner.session_cancel.lock().unwrap().is_none() {
        return;
    }
    for consumer_id in inner.subscriptions.dedup_consumers() {
        // It fails when the client is closing, and then nothing is left to ask.
        let _ = inner.send_control(cursor_request(inner, consumer_id));
    }
}

/// Ask how far a consumer is acked. [`on_ack_state`] takes the answer.
pub(crate) fn cursor_request(inner: &Inner, consumer_id: u32) -> Bytes {
    encode_ack_state_req_v2(inner.seq_alloc.next(), consumer_id)
}

/// Forget what the broker will never deliver again: all up to its cursor.
///
/// Only when it vouches for the cursor. A consumer it does not know may be
/// created again under the same name, and an entry kept in vain costs a little
/// disk, while one dropped in vain runs a handler twice.
pub(crate) fn on_ack_state(inner: &Inner, frame: &Bytes) {
    // A truncated one says nothing, and will be asked for again.
    let Ok((rep, _)) = AckStateRepFrame::ref_from_prefix(frame) else {
        return;
    };
    if rep.body.status.get() != ACK_STATUS_OK {
        return;
    }
    let consumer_id = rep.body.consumer_id.get();
    let Some(slot) = inner.subscriptions.dedup_of(consumer_id) else {
        return;
    };
    if let Err(e) = slot.confirm_up_to(rep.body.cursor.get()) {
        inner.metrics.ackstore_errors.fetch_add(1, Ordering::Relaxed);
        warn!(consumer_id, error = %e, "ackstore: confirm_up_to failed");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ackstore::{memory::MemoryStore, SlotRef};
    use crate::config::ClientConfig;
    use crate::state::subscriptions::Registration;
    use crate::transport::frame::{WritePool, WRITE_QUEUE_CAP};
    use arbitro_proto::v2::ingress::ack_state::ACK_STATUS_CONSUMER_UNKNOWN;

    const CONSUMER: u32 = 3;

    /// A subscription whose store holds what a dead session left.
    fn left_behind(seqs: &[u64]) -> (Arc<Inner>, Arc<dyn SlotRef>) {
        let store: Arc<dyn Store> = Arc::new(MemoryStore::new(0));
        let slot = store.slot("s", "c").unwrap();
        for &s in seqs {
            slot.record(s).unwrap();
        }
        let (pool, _consumer) = WritePool::new(8, WRITE_QUEUE_CAP);
        let (inner, _) = Inner::new(ClientConfig::default(), pool, Some(store));
        let _rx = inner.subscriptions.register(Registration {
            consumer_id: CONSUMER,
            stream_id: 1,
            fanout: false,
            dedup: Some(slot.clone()),
            sub_id: CONSUMER,
            filter: b"",
            frame: Bytes::new(),
            opened_by: 0,
        });
        (inner, slot)
    }

    fn answer(cursor: u64, status: u32) -> Bytes {
        let f = AckStateRepFrame::new(1, CONSUMER, 7, cursor, 1, 20, status);
        Bytes::copy_from_slice(zerocopy::IntoBytes::as_bytes(&f))
    }

    #[test]
    fn what_the_cursor_covers_is_forgotten_and_the_rest_stays() {
        let (inner, slot) = left_behind(&[5, 10, 15, 10_000]);
        on_ack_state(&inner, &answer(15, ACK_STATUS_OK));
        let info = slot.info();
        assert_eq!((info.live, info.min_seq), (1, 10_000));
        assert!(!slot.seen(5) && !slot.seen(10) && !slot.seen(15));
        assert!(slot.seen(10_000));
    }

    #[test]
    fn a_cursor_the_broker_does_not_vouch_for_forgets_nothing() {
        let (inner, slot) = left_behind(&[5, 10, 15, 10_000]);
        on_ack_state(&inner, &answer(10_000, ACK_STATUS_CONSUMER_UNKNOWN));
        assert_eq!(slot.info().live, 4);
        assert!(slot.seen(5) && slot.seen(10) && slot.seen(15) && slot.seen(10_000));
    }
}
