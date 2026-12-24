//! Acks and nacks. One gets no answer unless it is broken or asks for it: what
//! is not acked comes again. So nobody waits for the shard to be done with it
//! either, up to `Session::room_for_acks`.

use arbitro_proto::error::ErrorCode;
use arbitro_proto::v2::egress::ack_state::{AckBatchRespFrame, AckStateRepFrame};
use arbitro_proto::v2::ingress::ack_frame::{AckFrame, BatchAckFrame};
use arbitro_proto::v2::ingress::ack_state::{
    AckBatchFrame, AckStateReqFrame, ACK_BATCH_MAX_SEQS, ACK_STATUS_BATCH_TOO_LARGE,
    ACK_STATUS_CONSUMER_UNKNOWN, ACK_STATUS_OK,
};
use arbitro_proto::v2::ingress::nack_frame::{BatchNackFrame, NackFrame};
use smallvec::smallvec;

use super::{shard_down, whole_of, Answer, Consumer, Reply, Request};
use crate::shard::command::{AckCmd, AckEntries, AckEntry, NackCmd, ShardCommand};

/// The frame does not name the subscription: the shard looks for it.
const UNKNOWN: u32 = 0;

pub(super) async fn ack(request: &Request<'_>) -> Answer {
    let f: &AckFrame = request.whole()?;
    let one = |c: &Consumer<'_>| smallvec![entry(c, f.body.ack_seq.get(), f.body.sub_id.get())];
    settle(request, f.body.consumer_id.get(), one).await
}

pub(super) async fn batch_ack(request: &Request<'_>) -> Answer {
    let f: &BatchAckFrame = request.whole()?;
    let named = f.try_entries().ok_or(ErrorCode::InvalidEntryCount)?;
    let all = |c: &Consumer<'_>| {
        named.iter().map(|e| entry(c, e.seq.get(), e.sub_id.get())).collect()
    };
    settle(request, f.body.consumer_id.get(), all).await
}

/// Whoever asks is told how many of them were in flight.
async fn settle(
    request: &Request<'_>,
    consumer: u32,
    entries: impl FnOnce(&Consumer<'_>) -> AckEntries,
) -> Answer {
    let Some(consumer) = request.consumer(consumer) else {
        return if request.asks { Err(ErrorCode::ConsumerNotFound) } else { Ok(Reply::Nothing) };
    };
    let acked = acked(request, &consumer, entries(&consumer)).await?;
    if request.asks {
        return consumer.shard.answered_ack(acked).await.map(Reply::Done).map_err(shard_down);
    }
    hand_over(&consumer, ShardCommand::Ack(acked)).await
}

/// The consumer never wants it again.
pub(super) async fn ack_term(request: &Request<'_>) -> Answer {
    let f: &AckFrame = request.whole()?;
    let Some(consumer) = request.consumer(f.body.consumer_id.get()) else {
        return Ok(Reply::Nothing);
    };
    let entries = smallvec![entry(&consumer, f.body.ack_seq.get(), f.body.sub_id.get())];
    let acked = ShardCommand::AckTerm(acked(request, &consumer, entries).await?);
    hand_over(&consumer, acked).await
}

/// Delivered again at once: the frame has no field for a delay.
pub(super) async fn nack(request: &Request<'_>) -> Answer {
    let f: &NackFrame = request.whole()?;
    let Some(consumer) = request.consumer(f.body.consumer_id.get()) else {
        return Ok(Reply::Nothing);
    };
    let entries = smallvec![entry(&consumer, f.body.nack_seq.get(), UNKNOWN)];
    nacked(request, &consumer, entries, 0).await
}

pub(super) async fn batch_nack(request: &Request<'_>) -> Answer {
    let f: &BatchNackFrame = request.whole()?;
    let named = f.try_entries().ok_or(ErrorCode::InvalidEntryCount)?;
    let Some(consumer) = request.consumer(f.body.consumer_id.get()) else {
        return Ok(Reply::Nothing);
    };
    for together in named.chunk_by(|a, b| a.delay_ms == b.delay_ms) {
        let entries = together.iter().map(|e| entry(&consumer, e.seq.get(), UNKNOWN)).collect();
        nacked(request, &consumer, entries, together[0].delay_ms.get()).await?;
    }
    Ok(Reply::Nothing)
}

/// How far a consumer got. The client forgets what it remembers up to there.
pub(super) async fn state(request: &Request<'_>) -> Answer {
    let f: &AckStateReqFrame = request.whole()?;
    let (seq, id) = (request.seq, f.body.consumer_id.get());
    let says = |generation, cursor, low, high, status| {
        let reply = AckStateRepFrame::new(seq, id, generation, cursor, low, high, status);
        Ok(Reply::Frame(whole_of(&reply)))
    };
    let Some(consumer) = request.consumer(id) else {
        return says(0, 0, 0, 0, ACK_STATUS_CONSUMER_UNKNOWN);
    };
    let cursor = consumer.shard.consumer_cursor(consumer.id).await.map_err(shard_down)?;
    let generation = request.names().consumer_generation(consumer.id).unwrap_or(0);
    let stored = request.router().store_for(consumer.stream).lock().info();
    says(generation, cursor, stored.first_seq, stored.last_seq, ACK_STATUS_OK)
}

/// A batch of acks with an answer. The client goes by the new cursor.
pub(super) async fn answered_batch(request: &Request<'_>) -> Answer {
    let f: &AckBatchFrame = request.whole()?;
    let seqs = f.try_seqs().ok_or(ErrorCode::InvalidEntryCount)?;
    let (seq, id) = (request.seq, f.body.consumer_id.get());
    let says = |cursor, accepted, ignored, gone, status| {
        let reply = AckBatchRespFrame::new(seq, id, cursor, accepted, ignored, gone, 0, status);
        Ok(Reply::Frame(whole_of(&reply)))
    };
    if seqs.len() > ACK_BATCH_MAX_SEQS {
        return says(0, 0, 0, 0, ACK_STATUS_BATCH_TOO_LARGE);
    }
    let Some(consumer) = request.consumer(id) else {
        return says(0, 0, 0, 0, ACK_STATUS_CONSUMER_UNKNOWN);
    };
    let before = consumer.shard.consumer_cursor(consumer.id).await.map_err(shard_down)?;
    let low = request.router().store_for(consumer.stream).lock().info().first_seq;
    // The counts only inform. The shard is told of every seq: one that was
    // purged meanwhile may still be in flight.
    let ignored = seqs.iter().filter(|seq| seq.get() <= before).count() as u32;
    let gone = seqs.iter().filter(|seq| (before + 1..low).contains(&seq.get())).count() as u32;
    let entries = seqs.iter().map(|seq| entry(&consumer, seq.get(), UNKNOWN)).collect();
    let acked = acked(request, &consumer, entries).await?;
    let accepted = consumer.shard.answered_ack(acked).await.map_err(shard_down)? as u32;
    let cursor = consumer.shard.consumer_cursor(consumer.id).await.map_err(shard_down)?;
    says(cursor, accepted, ignored, gone, ACK_STATUS_OK)
}

fn entry(consumer: &Consumer<'_>, seq: u64, sub_id: u32) -> AckEntry {
    AckEntry { stream_id: consumer.stream, seq, sub_id }
}

async fn acked(
    request: &Request<'_>,
    consumer: &Consumer<'_>,
    entries: AckEntries,
) -> Result<AckCmd, ErrorCode> {
    let room = request.session.room_for_acks().await.map_err(|_| ErrorCode::InternalError)?;
    Ok(AckCmd { consumer_id: consumer.id, conn_id: request.session.id, entries, room })
}

async fn nacked(
    request: &Request<'_>,
    consumer: &Consumer<'_>,
    entries: AckEntries,
    delay_ms: u32,
) -> Answer {
    let AckCmd { consumer_id, conn_id, entries, room } = acked(request, consumer, entries).await?;
    let nacked = NackCmd { consumer_id, conn_id, entries, delay_ms, room };
    hand_over(consumer, ShardCommand::Nack(nacked)).await
}

async fn hand_over(consumer: &Consumer<'_>, command: ShardCommand) -> Answer {
    consumer.shard.send(command).await.map(|()| Reply::Nothing).map_err(shard_down)
}
