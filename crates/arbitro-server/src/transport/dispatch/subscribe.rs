//! Opening and closing subscriptions.

use std::collections::BTreeMap;

use arbitro_engine_v2::catalog::SubscriptionConfig;
use arbitro_engine_v2::types::{ConnectionId, QueueId};
use arbitro_proto::error::ErrorCode;
use arbitro_proto::v2::cold::{
    ColdBody, RepSubscribeBatch, Subscribe, SubscribeBatch, SubscribeReject, Unsubscribe,
    MAX_FILTERS_PER_SUBSCRIPTION, MAX_SUBSCRIBE_BATCH,
};
use arbitro_proto::validate::validate_subject;

use super::{shard_down, Answer, Reply, Request};
use crate::catalog::rules::{subscription_rules, Violation};
use crate::shard::command::SubscribeEntry;
use crate::shard::ShardHandle;

/// In an answer, beside the id of the consumer: every connection of it gets
/// every message. The broker says so because the consumer may have been there
/// before, with another mode than the client asked for.
const FANOUT: u64 = 1 << 63;

pub(super) async fn subscribe(request: &Request<'_>) -> Answer {
    let asked = request.cold(ErrorCode::BufferTooShort)?;
    let opened = open(request, vec![asked]).await.pop();
    opened.unwrap_or(Err(ErrorCode::InternalError)).map(Reply::Done)
}

/// N subscriptions in one round trip. One that is refused does not take the
/// others with it. The answer names only those, or, if there is nothing else
/// to say, why all of them were refused.
pub(super) async fn subscribe_batch(request: &Request<'_>) -> Answer {
    let SubscribeBatch { entries } = request.cold(ErrorCode::BufferTooShort)?;
    if entries.is_empty() || entries.len() > MAX_SUBSCRIBE_BATCH {
        return Err(ErrorCode::InvalidEntryCount);
    }
    let ids: Vec<u32> = entries.iter().map(|asked| asked.subscription_id).collect();
    let opened = open(request, entries).await;
    let mut done = RepSubscribeBatch { ok: 0, errors: Vec::new(), fanout_consumers: Vec::new() };
    for (subscription_id, opened) in ids.into_iter().zip(opened) {
        match opened {
            Ok(reference) => {
                done.ok += 1;
                let consumer = reference as u32;
                if reference & FANOUT != 0 && !done.fanout_consumers.contains(&consumer) {
                    done.fanout_consumers.push(consumer);
                }
            }
            Err(code) => {
                done.errors.push(SubscribeReject { subscription_id, code: code.as_u16() });
            }
        }
    }
    let why = done.errors.first().map_or(0, |refused| refused.code);
    if done.ok == 0 && done.errors.iter().all(|refused| refused.code == why) {
        return Err(ErrorCode::from_u16(why).unwrap_or(ErrorCode::InternalError));
    }
    Ok(Reply::Frame(done.encode(request.seq)))
}

/// What became of each, in their order: the id of its consumer, with `FANOUT`,
/// or why it was refused. A shard gets all of its own at once.
async fn open(request: &Request<'_>, asked: Vec<Subscribe>) -> Vec<Result<u64, ErrorCode>> {
    let mut opened = Vec::with_capacity(asked.len());
    let mut seen = Vec::with_capacity(asked.len());
    let mut groups = BTreeMap::<u32, Group<'_>>::new();
    for (at, asked) in asked.into_iter().enumerate() {
        let subscription_id = asked.subscription_id;
        // The second would take the place of the first, and both be counted.
        let ready = match seen.contains(&subscription_id) {
            true => Err(ErrorCode::InvalidSubscriptionFilter),
            false => prepare(request, asked),
        };
        seen.push(subscription_id);
        opened.push(ready.map(|Ready { shard, entry, fresh, reference }| {
            let group = groups.entry(shard.shard_id()).or_insert_with(|| Group::new(shard));
            group.entries.push(entry);
            group.sent.push(Sent { at, subscription_id, fresh });
            reference
        }));
    }
    let conn_id = request.session.id;
    for Group { shard, entries, sent } in groups.into_values() {
        let answers = shard.subscribe(ConnectionId(conn_id), entries).await.map_err(shard_down);
        for (i, Sent { at, subscription_id, fresh }) in sent.into_iter().enumerate() {
            let refused = match &answers {
                Ok(subscribed) if subscribed.get(i) == Some(&true) => continue,
                Ok(_) => ErrorCode::ConsumerNotFound,
                Err(down) => *down,
            };
            if fresh {
                request.names().forget_subscription(conn_id, subscription_id);
            }
            opened[at] = Err(refused);
        }
    }
    opened
}

/// What one shard is asked for.
struct Group<'a> {
    shard: &'a ShardHandle,
    entries: Vec<SubscribeEntry>,
    /// One for each of `entries`.
    sent: Vec<Sent>,
}

impl<'a> Group<'a> {
    fn new(shard: &'a ShardHandle) -> Self {
        Self { shard, entries: Vec::new(), sent: Vec::new() }
    }
}

struct Sent {
    /// Where it was in the request.
    at: usize,
    subscription_id: u32,
    fresh: bool,
}

/// Nothing speaks against it. Its shard has the last word.
struct Ready<'a> {
    shard: &'a ShardHandle,
    entry: SubscribeEntry,
    /// The connection did not have it before.
    fresh: bool,
    /// The id of its consumer, with `FANOUT`.
    reference: u64,
}

fn prepare<'a>(request: &Request<'a>, asked: Subscribe) -> Result<Ready<'a>, ErrorCode> {
    let Subscribe { consumer_id, subscription_id, mut filters } = asked;
    if filters.len() > MAX_FILTERS_PER_SUBSCRIPTION {
        return Err(ErrorCode::InvalidEntryCount);
    }
    // An empty one says nothing, and none at all is everything.
    filters.retain(|filter| !filter.is_empty());
    if filters.iter().any(|filter| validate_subject(filter).is_err()) {
        return Err(ErrorCode::InvalidLength);
    }
    let (names, conn_id) = (request.names(), request.session.id);
    let consumer = request.consumer(consumer_id).ok_or(ErrorCode::ConsumerNotFound)?;
    let queue = names.consumer_queue(consumer.id).ok_or(ErrorCode::ConsumerNotFound)?;
    // B1/B2/B3: inside its consumer. Several of one consumer may overlap.
    let of_consumer = names.consumer_filter(consumer.id);
    let filters = subscription_rules::on_create(subscription_id, &filters, &of_consumer)
        .map_err(Violation::wire_code)?;
    // The client counts from 1 inside its connection. `None`: it has as many
    // as it may have.
    let (id, fresh) = names
        .resolve_subscription(conn_id, subscription_id, consumer.id)
        .ok_or(ErrorCode::InvalidEntryCount)?;
    let (deliver_policy, start_seq) = names.consumer_deliver_policy(consumer.id).unwrap_or_default();
    let config = SubscriptionConfig {
        id,
        // It rides every delivery and comes back on every ack.
        external_id: subscription_id,
        stream_id: consumer.stream,
        consumer_id: consumer.id,
        filters,
    };
    let fanout = if queue == QueueId(0) { FANOUT } else { 0 };
    Ok(Ready {
        shard: consumer.shard,
        entry: SubscribeEntry { config, deliver_policy, start_seq },
        fresh,
        reference: u64::from(consumer_id) | fanout,
    })
}

/// Without a `subscription_id`, every one that this connection has of the
/// consumer.
pub(super) async fn unsubscribe(request: &Request<'_>) -> Answer {
    let asked: Unsubscribe = request.cold(ErrorCode::BufferTooShort)?;
    let (names, conn_id) = (request.names(), request.session.id);
    let consumer = request.consumer(asked.consumer_id).ok_or(ErrorCode::ConsumerNotFound)?;
    let only = match asked.subscription_id {
        None => None,
        Some(id) => match names.subscription_for(conn_id, id) {
            Some(id) => Some(id),
            // It never opened that one: there is nothing to close.
            None => return Ok(Reply::Done(request.seq)),
        },
    };
    let closed = consumer.shard.unsubscribe(ConnectionId(conn_id), consumer.id, only).await;
    closed.map_err(shard_down)?;
    match asked.subscription_id {
        Some(id) => names.forget_subscription(conn_id, id),
        None => names.drop_consumer_subscriptions(conn_id, consumer.id),
    }
    Ok(Reply::Done(request.seq))
}
