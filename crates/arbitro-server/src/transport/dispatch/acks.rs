//! Acks and nacks. A plain one gets no answer unless it is broken: what is not
//! acked comes again.

use arbitro_engine_v2::AckEntry;
use arbitro_proto::error::ErrorCode;
use arbitro_proto::v2::egress::ack_state::{AckBatchRespFrame, AckStateRepFrame};
use arbitro_proto::v2::ingress::ack_frame::{AckFrame, BatchAckFrame};
use arbitro_proto::v2::ingress::ack_state::{
    AckBatchFrame, AckStateReqFrame, ACK_BATCH_MAX_SEQS, ACK_STATUS_BATCH_TOO_LARGE,
    ACK_STATUS_CONSUMER_UNKNOWN, ACK_STATUS_OK,
};
use arbitro_proto::v2::ingress::nack_frame::{BatchNackFrame, NackFrame};

use super::{shard_down, Answer, Consumer, Request};

/// The frame does not name the subscription: the shard looks for it.
const UNKNOWN: u32 = 0;

pub(super) async fn ack(request: &Request<'_>) -> Answer {
    let f: &AckFrame = request.whole()?;
    let Some(consumer) = request.consumer(f.body.consumer_id.get()) else {
        return Ok(None);
    };
    let entry = entry(&consumer, f.body.ack_seq.get(), f.body.sub_id.get());
    let acked = consumer.shard.ack(consumer.id, request.session.id, vec![entry]);
    acked.await.map(|_| None).map_err(shard_down)
}

/// The consumer never wants it again.
pub(super) async fn ack_term(request: &Request<'_>) -> Answer {
    let f: &AckFrame = request.whole()?;
    let Some(consumer) = request.consumer(f.body.consumer_id.get()) else {
        return Ok(None);
    };
    let entry = entry(&consumer, f.body.ack_seq.get(), f.body.sub_id.get());
    let acked = consumer.shard.ack_term(consumer.id, request.session.id, vec![entry]);
    acked.await.map(|_| None).map_err(shard_down)
}

pub(super) async fn batch_ack(request: &Request<'_>) -> Answer {
    let f: &BatchAckFrame = request.whole()?;
    let acked = f.try_entries().ok_or(ErrorCode::InvalidEntryCount)?;
    let Some(consumer) = request.consumer(f.body.consumer_id.get()) else {
        return Ok(None);
    };
    let entries = acked.iter().map(|e| entry(&consumer, e.seq.get(), e.sub_id.get())).collect();
    let acked = consumer.shard.ack(consumer.id, request.session.id, entries);
    acked.await.map(|_| None).map_err(shard_down)
}

/// Delivered again at once: the frame has no field for a delay.
pub(super) async fn nack(request: &Request<'_>) -> Answer {
    let f: &NackFrame = request.whole()?;
    let Some(consumer) = request.consumer(f.body.consumer_id.get()) else {
        return Ok(None);
    };
    let entry = entry(&consumer, f.body.nack_seq.get(), UNKNOWN);
    let nacked = consumer.shard.nack(consumer.id, request.session.id, vec![entry], 0);
    nacked.await.map(|_| None).map_err(shard_down)
}

pub(super) async fn batch_nack(request: &Request<'_>) -> Answer {
    let f: &BatchNackFrame = request.whole()?;
    let nacked = f.try_entries().ok_or(ErrorCode::InvalidEntryCount)?;
    let Some(consumer) = request.consumer(f.body.consumer_id.get()) else {
        return Ok(None);
    };
    let entries = nacked.iter().map(|e| entry(&consumer, e.seq.get(), UNKNOWN)).collect();
    // One delay for all of them.
    let delay_ms = nacked.iter().map(|e| e.delay_ms.get()).max().unwrap_or(0);
    let nacked = consumer.shard.nack(consumer.id, request.session.id, entries, delay_ms);
    nacked.await.map(|_| None).map_err(shard_down)
}

/// How far a consumer got. The client forgets what it remembers up to there.
pub(super) async fn state(request: &Request<'_>) -> Answer {
    let f: &AckStateReqFrame = request.whole()?;
    let (seq, id) = (request.seq, f.body.consumer_id.get());
    let Some(consumer) = request.consumer(id) else {
        let unknown = ACK_STATUS_CONSUMER_UNKNOWN;
        return request.send(&AckStateRepFrame::new(seq, id, 0, 0, 0, 0, unknown));
    };
    let cursor = consumer.shard.consumer_cursor(consumer.id).await.map_err(shard_down)?;
    let generation = request.names().consumer_generation(consumer.id).unwrap_or(0);
    let stored = request.router().store_for(consumer.stream).lock().info();
    let (low, high) = (stored.first_seq, stored.last_seq);
    request.send(&AckStateRepFrame::new(seq, id, generation, cursor, low, high, ACK_STATUS_OK))
}

/// A batch of acks with an answer. The client goes by the new cursor.
pub(super) async fn answered_batch(request: &Request<'_>) -> Answer {
    let f: &AckBatchFrame = request.whole()?;
    let seqs = f.try_seqs().ok_or(ErrorCode::InvalidEntryCount)?;
    let (seq, id) = (request.seq, f.body.consumer_id.get());
    let refused = |status| {
        request.send(&AckBatchRespFrame::new(seq, id, 0, 0, 0, 0, 0, status))
    };
    if seqs.len() > ACK_BATCH_MAX_SEQS {
        return refused(ACK_STATUS_BATCH_TOO_LARGE);
    }
    let Some(consumer) = request.consumer(id) else {
        return refused(ACK_STATUS_CONSUMER_UNKNOWN);
    };
    let before = consumer.shard.consumer_cursor(consumer.id).await.map_err(shard_down)?;
    let low = request.router().store_for(consumer.stream).lock().info().first_seq;
    // The counts only inform. The shard is told of every seq: one that was
    // purged meanwhile may still be in flight.
    let ignored = seqs.iter().filter(|seq| seq.get() <= before).count() as u32;
    let gone = seqs.iter().filter(|seq| (before + 1..low).contains(&seq.get())).count() as u32;
    let entries = seqs.iter().map(|seq| entry(&consumer, seq.get(), UNKNOWN)).collect();
    let taken = consumer.shard.ack(consumer.id, request.session.id, entries);
    let accepted = match taken.await.map_err(shard_down)?.rejected {
        0 => seqs.len() as u32 - ignored - gone,
        _ => 0,
    };
    let cursor = consumer.shard.consumer_cursor(consumer.id).await.map_err(shard_down)?;
    let status = ACK_STATUS_OK;
    request.send(&AckBatchRespFrame::new(seq, id, cursor, accepted, ignored, gone, 0, status))
}

fn entry(consumer: &Consumer<'_>, seq: u64, sub_id: u32) -> AckEntry {
    AckEntry { stream_id: consumer.stream, seq, sub_id }
}
