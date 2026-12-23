//! Streams and consumers: creating, deleting, looking at them.
//!
//! What changes the catalog goes through `crate::catalog`, by way of the
//! cluster if there is one.

use arbitro_engine_v2::common::wire_hash_32;
use arbitro_engine_v2::types::StreamId;
use arbitro_proto::action::Action;
use arbitro_proto::error::ErrorCode;
use arbitro_proto::v2::cold::{
    ColdBody, ConsumerStats, DeleteConsumer, DeleteMessage, DeleteStream, DrainSubject,
    GetConsumer, GetStream, ListConsumers, ListStreams, PauseConsumer, PurgeStream,
    ResumeConsumer,
};

use super::{shard_down, Answer, Reply, Request};
use crate::catalog::{Change, Outcome};
use crate::shard::list_cache::ConsumerList;
use crate::transport::registry::QuotaKind;

/// The body of a request that is not a subscribe.
fn asked<T: ColdBody>(request: &Request<'_>) -> Result<T, ErrorCode> {
    request.cold(ErrorCode::InternalError)
}

async fn change(request: &Request<'_>, change: Change) -> Outcome {
    #[cfg(feature = "cluster")]
    if let Some(cluster) = &request.service.cluster {
        return cluster.change(change).await;
    }
    crate::catalog::apply(request.router(), &change).await
}

/// SEC-6: what is new counts for the connection that asked for it.
async fn create(request: &Request<'_>, kind: QuotaKind, asked: Change) -> Answer {
    let (registry, conn_id) = (&request.service.registry, request.session.id);
    if !registry.check_and_incr_quota(conn_id, kind) {
        return Err(match kind {
            QuotaKind::Stream => ErrorCode::StreamFull,
            _ => ErrorCode::ConsumerAlreadyExists,
        });
    }
    let done = change(request, asked).await;
    if !done.is_ok_and(|applied| applied.new) {
        registry.release_quota(conn_id, kind);
    }
    done.map(|applied| Reply::Done(u64::from(applied.id)))
}

// ── Streams ─────────────────────────────────────────────────────────────

pub(super) async fn create_stream(request: &Request<'_>) -> Answer {
    create(request, QuotaKind::Stream, Change::CreateStream(asked(request)?)).await
}

pub(super) async fn delete_stream(request: &Request<'_>) -> Answer {
    let DeleteStream { name } = asked(request)?;
    change(request, Change::DeleteStream { name }).await?;
    Ok(Reply::Done(request.seq))
}

pub(super) fn get_stream(request: &Request<'_>) -> Answer {
    let GetStream { name } = asked(request)?;
    stream(request, &name)?;
    Ok(Reply::Done(u64::from(wire_hash_32(&name))))
}

pub(super) async fn purge_stream(request: &Request<'_>) -> Answer {
    let PurgeStream { name } = asked(request)?;
    let stream = stream(request, &name)?;
    let shard = request.router().shard_for(stream);
    shard.purge_stream(stream).await.map(Reply::Done).map_err(shard_down)
}

pub(super) async fn drain_subject(request: &Request<'_>) -> Answer {
    let DrainSubject { name, subject } = asked(request)?;
    let stream = stream(request, &name)?;
    let shard = request.router().shard_for(stream);
    shard.drain_subject(stream, subject).await.map(Reply::Done).map_err(shard_down)
}

pub(super) async fn delete_message(request: &Request<'_>) -> Answer {
    let DeleteMessage { name, seq } = asked(request)?;
    let stream = stream(request, &name)?;
    let found = request.router().shard_for(stream).delete_message(stream, seq).await;
    found.map(|found| Reply::Done(u64::from(found))).map_err(shard_down)
}

fn stream(request: &Request<'_>, name: &[u8]) -> Result<StreamId, ErrorCode> {
    request.names().stream_seq(wire_hash_32(name)).ok_or(ErrorCode::StreamNotFound)
}

/// `[count: u32]`, then `[wire id: u32][name_len: u16][name]` for each.
pub(super) async fn list_streams(request: &Request<'_>) -> Answer {
    let ListStreams { offset, limit } = asked(request)?;
    let streams = request.router().list_streams().await.map_err(shard_down)?;
    let page = page(&streams, offset, limit);
    let mut body = (page.len() as u32).to_le_bytes().to_vec();
    for (id, name) in page {
        let wire_id = request.names().stream_wire(StreamId(*id)).unwrap_or(*id);
        body.extend_from_slice(&wire_id.to_le_bytes());
        body.extend_from_slice(&(name.len() as u16).to_le_bytes());
        body.extend_from_slice(name);
    }
    request.reply_with(Action::ListStreams, &body)
}

/// `limit` 0 is no limit.
fn page<T>(all: &[T], offset: u32, limit: u32) -> &[T] {
    let rest = all.get(offset as usize..).unwrap_or_default();
    match limit {
        0 => rest,
        limit => &rest[..rest.len().min(limit as usize)],
    }
}

// ── Consumers ───────────────────────────────────────────────────────────

pub(super) async fn create_consumer(request: &Request<'_>) -> Answer {
    create(request, QuotaKind::Consumer, Change::CreateConsumer(asked(request)?)).await
}

pub(super) async fn delete_consumer(request: &Request<'_>) -> Answer {
    let DeleteConsumer { consumer_id } = asked(request)?;
    let names = request.names();
    let consumer = request.consumer(consumer_id).ok_or(ErrorCode::ConsumerNotFound)?;
    // By name: on another node of a cluster it has another id.
    let stream_id = names.stream_wire(consumer.stream).ok_or(ErrorCode::ConsumerNotFound)?;
    let name = names.consumer_name(consumer.id).ok_or(ErrorCode::ConsumerNotFound)?;
    change(request, Change::DeleteConsumer { stream_id, name }).await?;
    Ok(Reply::Done(request.seq))
}

pub(super) fn get_consumer(request: &Request<'_>) -> Answer {
    let GetConsumer { stream_id, name } = asked(request)?;
    let names = request.names();
    let stream = names.stream_seq(stream_id).ok_or(ErrorCode::StreamNotFound)?;
    let id = names.consumer_id(stream, &name).ok_or(ErrorCode::ConsumerNotFound)?;
    Ok(Reply::Done(u64::from(id.raw())))
}

pub(super) async fn pause_consumer(request: &Request<'_>) -> Answer {
    let PauseConsumer { consumer_id } = asked(request)?;
    let consumer = request.consumer(consumer_id).ok_or(ErrorCode::ConsumerNotFound)?;
    let paused = consumer.shard.pause_consumer(consumer.id).await.map_err(shard_down)?;
    request.router().invalidate_list_cache();
    paused.then_some(Reply::Done(request.seq)).ok_or(ErrorCode::ConsumerNotFound)
}

pub(super) async fn resume_consumer(request: &Request<'_>) -> Answer {
    let ResumeConsumer { consumer_id } = asked(request)?;
    let consumer = request.consumer(consumer_id).ok_or(ErrorCode::ConsumerNotFound)?;
    let resumed = consumer.shard.resume_consumer(consumer.id).await.map_err(shard_down)?;
    request.router().invalidate_list_cache();
    resumed.then_some(Reply::Done(request.seq)).ok_or(ErrorCode::ConsumerNotFound)
}

/// How many messages wait for its ack. One that is gone has none.
pub(super) async fn consumer_stats(request: &Request<'_>) -> Answer {
    let ConsumerStats { consumer_id } = asked(request)?;
    let Some(consumer) = request.consumer(consumer_id) else {
        return Ok(Reply::Done(0));
    };
    consumer.shard.consumer_pending(consumer.id).await.map(Reply::Done).map_err(shard_down)
}

/// `[count: u32]`, then `[id: u32][stream: u32][queue: u32][paused: u8]` for
/// each. `stream_id` 0 asks for those of all streams.
pub(super) async fn list_consumers(request: &Request<'_>) -> Answer {
    let ListConsumers { stream_id, offset, limit } = asked(request)?;
    let all = request.router().list_consumers().await.map_err(shard_down)?;
    let of_stream: ConsumerList;
    let consumers = match stream_id {
        0 => &all[..],
        wire_id => {
            let stream = request.names().stream_seq(wire_id);
            let of = |consumer: &&(u32, u32, u32, bool)| stream == Some(StreamId(consumer.1));
            of_stream = all.iter().filter(of).copied().collect();
            &of_stream[..]
        }
    };
    let page = page(consumers, offset, limit);
    let mut body = (page.len() as u32).to_le_bytes().to_vec();
    for (id, stream, queue, paused) in page {
        body.extend_from_slice(&id.to_le_bytes());
        body.extend_from_slice(&stream.to_le_bytes());
        body.extend_from_slice(&queue.to_le_bytes());
        body.push(u8::from(*paused));
    }
    request.reply_with(Action::ListConsumers, &body)
}

#[cfg(test)]
mod tests {
    use super::page;

    #[test]
    fn a_page_is_what_was_asked_for() {
        let all = [1, 2, 3, 4, 5];
        assert_eq!(page(&all, 0, 2), [1, 2]);
        assert_eq!(page(&all, 4, 2), [5]);
        assert_eq!(page(&all, 1, 0), [2, 3, 4, 5]);
        assert!(page(&all, 5, 2).is_empty() && page(&all, u32::MAX, u32::MAX).is_empty());
    }
}
