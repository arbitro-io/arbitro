//! Creating and deleting consumers.

use arbitro_engine_v2::catalog::ConsumerConfig;
use arbitro_engine_v2::types::{AckPolicy, ConsumerId, QueueId, StreamId};
use arbitro_proto::error::ErrorCode;
use arbitro_proto::v2::cold::{CreateConsumer, SubjectLimit, MAX_SUBJECT_LIMITS};
use arbitro_proto::validate::{validate_name, validate_subject};

use super::records::Record;
use super::rules::{consumer_rules, Violation};
use super::{not_written, records, Applied, MetadataLog, Outcome};
use crate::common::NameRegistry;
use crate::shard::command::CreateConsumerReply;
use crate::shard::ShardRouter;

/// `DeliverPolicy::New`.
const DELIVER_NEW: u8 = 1;
/// `DeliverMode::Fanout`.
const FANOUT: u8 = 0;
/// For a consumer that sets none. Replies wait behind what a client has not
/// taken yet, so a whole backlog must not go out at once.
const DEFAULT_MAX_INFLIGHT: u32 = 1_000;

pub(super) async fn create(
    router: &ShardRouter,
    log: &mut MetadataLog,
    asked: &CreateConsumer,
) -> Outcome {
    let names = router.names();
    let stream = names.stream_seq(asked.stream_id).ok_or(ErrorCode::StreamNotFound)?;
    check(asked)?;
    let (id, registered) = names.get_or_create_consumer(stream, &asked.name);
    if id.raw() == u32::MAX {
        return Err(ErrorCode::ConsumerAlreadyExists);
    }
    let created = establish(router, stream, id, asked, Filter::ByTheRules).await;
    let written = created.and_then(|done| {
        let record = records::create_consumer(asked, done.start_seq);
        log.consumer_created(id, record).map_err(not_written)?;
        Ok(done.new)
    });
    if written.is_err() {
        go_back(router, log, stream, id, registered).await;
    }
    written.map(|new| Applied { id: id.raw(), new })
}

/// Bring back a consumer that was created before.
pub(super) async fn restore(
    router: &ShardRouter,
    asked: &CreateConsumer,
) -> Result<ConsumerId, String> {
    let names = router.names();
    // GROUP-1: written before a group was mandatory. It comes back when its
    // client asks for it with one.
    if asked.group.is_empty() {
        return Err("it has no group".into());
    }
    let stream = names.stream_seq(asked.stream_id).ok_or("its stream is not there")?;
    let (id, _) = names.get_or_create_consumer(stream, &asked.name);
    if id.raw() == u32::MAX {
        return Err("no id left for it".into());
    }
    let done = establish(router, stream, id, asked, Filter::AsBefore).await;
    done.map_err(|why| format!("{why:?}"))?;
    Ok(id)
}

pub(super) async fn delete(
    router: &ShardRouter,
    log: &mut MetadataLog,
    stream: StreamId,
    id: ConsumerId,
) -> Outcome {
    log.consumer_deleted(id, records::delete_consumer(id)).map_err(not_written)?;
    let deleted = router.shard_for(stream).delete_consumer(id).await;
    deleted.map_err(|_| ErrorCode::InternalError)?;
    router.names().remove_consumer_by_id(id);
    Ok(Applied { id: id.raw(), new: false })
}

/// `stream_id` is the wire id of its stream.
pub(super) fn find(
    names: &NameRegistry,
    stream_id: u32,
    name: &[u8],
) -> Option<(StreamId, ConsumerId)> {
    let stream = names.stream_seq(stream_id)?;
    Some((stream, names.consumer_id(stream, name)?))
}

/// H1: what the names, the match table and the log take without a look.
fn check(asked: &CreateConsumer) -> Result<(), ErrorCode> {
    let CreateConsumer { name, group, subject, subject_limits, .. } = asked;
    validate_name(name).map_err(|_| ErrorCode::InvalidLength)?;
    // GROUP-1: consumers without one would share the queue of nobody.
    if group.is_empty() {
        return Err(ErrorCode::InvalidConsumerConfig);
    }
    validate_name(group).map_err(|_| ErrorCode::InvalidLength)?;
    let subjects = subject_limits.iter().map(|limit| limit.pattern.as_slice());
    let mut subjects = subjects.chain((!subject.is_empty()).then_some(subject.as_slice()));
    if subject_limits.len() > MAX_SUBJECT_LIMITS || subjects.any(|s| validate_subject(s).is_err()) {
        return Err(ErrorCode::InvalidLength);
    }
    Ok(())
}

enum Filter {
    /// C3/C4: inside its stream, and beside its siblings.
    ByTheRules,
    /// The rules may be stricter than when it was created.
    AsBefore,
}

struct Established {
    new: bool,
    start_seq: u64,
}

/// Tell the shard, and what a subscribe goes by.
async fn establish(
    router: &ShardRouter,
    stream: StreamId,
    id: ConsumerId,
    asked: &CreateConsumer,
    rules: Filter,
) -> Result<Established, ErrorCode> {
    let names = router.names();
    let replaying = matches!(rules, Filter::AsBefore);
    let filter = resolve_filter(names, stream, id, &asked.subject, rules)?;
    let queue = queue_of(names, stream, asked).ok_or(ErrorCode::ConsumerAlreadyExists)?;
    let config = config(asked, stream, id, queue, &filter);
    let reply = router.shard_for(stream).create_consumer(config, limits(asked)).await;
    // A consumer holds its queue once, from when it is new.
    if !matches!(reply, Ok(CreateConsumerReply { code: 1, .. })) {
        names.release_queue(queue);
    }
    let reply = reply.map_err(|_| ErrorCode::InternalError)?;
    if reply.code > 1 {
        // GAP-3: it is there with another configuration, which stays.
        return Err(ErrorCode::InvalidConsumerConfig);
    }
    let new = reply.code == 1;
    let start_seq = match names.consumer_deliver_policy(id) {
        _ if replaying || asked.deliver_policy != DELIVER_NEW => asked.start_seq,
        // Another one from now on would skip what came since it was created.
        Some((DELIVER_NEW, since)) if !new => since,
        _ => reply.journal_tail,
    };
    names.set_consumer_filter(id, &filter);
    names.set_consumer_queue(id, queue);
    names.set_consumer_deliver_policy(id, asked.deliver_policy, start_seq);
    names.set_consumer_stream(id, stream);
    Ok(Established { new, start_seq })
}

fn resolve_filter(
    names: &NameRegistry,
    stream: StreamId,
    id: ConsumerId,
    subject: &[u8],
    rules: Filter,
) -> Result<Vec<u8>, ErrorCode> {
    let of_stream = names.stream_filter(stream);
    let siblings = match rules {
        Filter::ByTheRules => names.sibling_consumer_filters(stream, id),
        Filter::AsBefore => {
            return Ok(consumer_rules::inherits_the_stream_filter(subject, &of_stream).to_vec())
        }
    };
    let siblings: Vec<&[u8]> = siblings.iter().map(Vec::as_slice).collect();
    let resolved = consumer_rules::on_create(subject, &of_stream, &siblings);
    resolved.map(<[u8]>::to_vec).map_err(Violation::wire_code)
}

/// GAP-5: a fanout consumer is in no queue, whatever its group.
fn queue_of(names: &NameRegistry, stream: StreamId, asked: &CreateConsumer) -> Option<QueueId> {
    match asked.deliver_mode {
        FANOUT => Some(QueueId(0)),
        _ => names.get_or_create_queue(stream, &asked.group),
    }
}

fn config(
    asked: &CreateConsumer,
    stream_id: StreamId,
    id: ConsumerId,
    queue_id: QueueId,
    filter: &[u8],
) -> ConsumerConfig {
    let ack_policy = ack_policy(asked);
    ConsumerConfig {
        id,
        queue_id,
        stream_id,
        durable: true,
        ack_policy,
        max_inflight: match asked.max_inflight {
            // GAP-2: what is not acked is never in flight.
            _ if ack_policy == AckPolicy::None => u32::MAX,
            0 => DEFAULT_MAX_INFLIGHT,
            max => u32::from(max),
        },
        ack_wait_ms: asked.ack_wait_ms,
        max_nack: asked.max_nack.unwrap_or(0),
        filter: filter.into(),
    }
}

fn ack_policy(asked: &CreateConsumer) -> AckPolicy {
    match asked.ack_policy {
        0 => AckPolicy::None,
        _ => AckPolicy::Explicit,
    }
}

/// B6: without acks nothing would ever free a subject that is full.
fn limits(asked: &CreateConsumer) -> Vec<(Vec<u8>, u32)> {
    if ack_policy(asked) == AckPolicy::None {
        return Vec::new();
    }
    // Kept, so that a subject can be free of the limit of a pattern.
    let limit = |s: &SubjectLimit| if s.limit == 0 { u32::MAX } else { s.limit };
    asked.subject_limits.iter().map(|s| (s.pattern.clone(), limit(s))).collect()
}

/// After a refusal: back to what is written down.
async fn go_back(
    router: &ShardRouter,
    log: &MetadataLog,
    stream: StreamId,
    id: ConsumerId,
    registered: bool,
) {
    let back = match log.consumer(id).and_then(records::read) {
        Some(Record::CreateConsumer(before)) if !registered => {
            establish(router, stream, id, &before, Filter::AsBefore).await.is_ok()
        }
        _ => {
            let gone = router.shard_for(stream).delete_consumer(id).await.is_ok();
            router.names().remove_consumer_by_id(id);
            gone
        }
    };
    if !back {
        tracing::error!(?id, "a refused change of a consumer stays until the restart");
    }
}
