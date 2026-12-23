//! What a restart has to work out from the stored messages.

use arbitro_engine_v2::types::StreamId;
use arbitro_store::flags::TOMBSTONE;

use crate::shard::idempotency::{idempotency_for_stream, idempotency_hash, stored_msg_id};
use crate::shard::router::ShardRouter;

/// Remember the msg_ids that a retry may still come with: those stored within
/// the `idempotency_window_ms` of their stream.
///
/// After every shard applied its retention: a message that is gone, or was a
/// deleted stream's, does not hold its id.
pub(crate) async fn rebuild_idempotency(server: &ShardRouter) -> std::io::Result<()> {
    let mut recovered = 0;
    for shard in 0..server.shard_count() {
        let listed = server.shard(shard).list_streams().await;
        for (id, _name) in listed.map_err(std::io::Error::other)?.streams {
            recovered += rebuild_stream(server, StreamId(id));
        }
    }
    if recovered > 0 {
        tracing::info!(count = recovered, "idempotency tracker rebuilt from journal");
    }
    Ok(())
}

fn rebuild_stream(server: &ShardRouter, stream: StreamId) -> u64 {
    let window_ms = u64::from(server.names().stream_idempotency_window_ms(stream));
    if window_ms == 0 {
        return 0;
    }
    let now_ms = server.now_ms();
    // Tracker, then store: the order a publish takes them in.
    let tracker = idempotency_for_stream(server.idempotency_for(stream), stream);
    let mut tracker = tracker.lock();
    tracker.advance_to(now_ms);
    let store = server.store_for(stream).lock();
    let info = store.info();
    let mut recovered = 0;
    let read = store.for_each(info.first_seq, info.last_seq + 1, &mut |entry| {
        if entry.stream_id != stream.raw() || entry.flags & TOMBSTONE != 0 {
            return;
        }
        let left_ms = window_ms.saturating_sub(now_ms.saturating_sub(entry.timestamp));
        let Some(msg_id) = stored_msg_id(entry.flags, entry.payload).filter(|_| left_ms > 0) else {
            return;
        };
        tracker.record(stream, idempotency_hash(msg_id), msg_id, left_ms as u32);
        recovered += 1;
    });
    if let Err(e) = read {
        tracing::error!(?stream, error = %e, "msg_ids after a failed read are not recovered");
    }
    recovered
}
