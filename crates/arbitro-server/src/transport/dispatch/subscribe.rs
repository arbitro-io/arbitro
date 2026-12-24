//! Opening and closing subscriptions.

use std::collections::BTreeMap;

use arbitro_common::name_registry::SubscriptionRefused;
use arbitro_engine_v2::catalog::SubscriptionConfig;
use arbitro_engine_v2::types::{ConnectionId, ConsumerId, QueueId};
use arbitro_proto::action::Action;
use arbitro_proto::error::ErrorCode;
use arbitro_proto::v2::cold::{
    ColdBody, RepSubscribeBatch, Subscribe, SubscribeBatch, SubscribeReject, Unsubscribe,
    MAX_COLD_BODY_BYTES, MAX_FILTERS_PER_SUBSCRIPTION, MAX_SUBSCRIBE_BATCH,
};
use arbitro_proto::v2::header::Header;
use arbitro_proto::validate::validate_subject;
use zerocopy::FromBytes;

use super::{shard_down, Answer, Consumer, Reply, Request};
use crate::catalog::rules::{subscription_rules, Violation};
use crate::shard::command::{Ending, SubscribeEntry};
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
    // The client counts from 1 inside its connection.
    let resolved = names.resolve_subscription(conn_id, subscription_id, consumer.id);
    let (id, fresh) = resolved.map_err(|refused| match refused {
        SubscriptionRefused::Taken => ErrorCode::InvalidSubscriptionFilter,
        SubscriptionRefused::TooMany => ErrorCode::InvalidEntryCount,
    })?;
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
    let consumer_id = ConsumerId(asked.consumer_id);
    let open = |asked| names.subscription_for(conn_id, asked, consumer_id);
    let Some(Consumer { shard, .. }) = request.consumer(asked.consumer_id) else {
        // It took all its subscriptions along: they no longer count.
        if asked.subscription_id.is_none_or(|asked| open(asked).is_some()) {
            names.drop_consumer_subscriptions(conn_id, consumer_id);
        }
        return Err(ErrorCode::ConsumerNotFound);
    };
    let Some(asked) = asked.subscription_id else {
        let all = vec![Ending { consumer_id, only: None }];
        shard.unsubscribe(ConnectionId(conn_id), all).await.map_err(shard_down)?;
        names.drop_consumer_subscriptions(conn_id, consumer_id);
        return Ok(Reply::Done(request.seq));
    };
    // It never opened that one, or one ahead of it took it along.
    let Some(id) = open(asked) else {
        return Ok(Reply::Done(request.seq));
    };
    let mut closed = vec![asked];
    let mut ending = vec![Ending { consumer_id, only: Some(id) }];
    // The shard copies its match tables for each command, not for each of them.
    for (consumer, asked) in closed_next(request.behind) {
        let next = request.consumer(consumer).filter(|c| c.shard.shard_id() == shard.shard_id());
        let open = next.and_then(|c| names.subscription_for(conn_id, asked, c.id));
        if let Some(id) = open {
            closed.push(asked);
            ending.push(Ending { consumer_id: ConsumerId(consumer), only: Some(id) });
        }
    }
    shard.unsubscribe(ConnectionId(conn_id), ending).await.map_err(shard_down)?;
    closed.into_iter().for_each(|asked| names.forget_subscription(conn_id, asked));
    Ok(Reply::Done(request.seq))
}

/// Consumer and subscription of every Unsubscribe that `bytes` starts with.
/// What is wrong with one, it is told when it is its turn.
fn closed_next(mut bytes: &[u8]) -> impl Iterator<Item = (u32, u32)> + '_ {
    let bodies = std::iter::from_fn(move || {
        let (header, rest) = Header::ref_from_prefix(bytes).ok()?;
        let len = header.msg_len.get() as usize;
        if header.action.get() != Action::Unsubscribe.as_u16() || len > MAX_COLD_BODY_BYTES {
            return None;
        }
        let (body, rest) = rest.split_at_checked(len)?;
        bytes = rest;
        Some(body)
    });
    bodies.filter_map(|body| {
        let asked = Unsubscribe::decode_body(body).ok()?;
        Some((asked.consumer_id, asked.subscription_id?))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use arbitro_proto::v2::cold::PauseConsumer;

    #[test]
    fn only_what_is_whole_and_next_in_line_is_closed_along() {
        let close = |consumer_id, subscription_id| {
            Unsubscribe { consumer_id, subscription_id }.encode(9).to_vec()
        };
        let row = [close(1, Some(5)), close(1, None), close(2, Some(6))].concat();
        let seen = |bytes: &[u8]| closed_next(bytes).collect::<Vec<_>>();
        assert_eq!(seen(&row), [(1, 5), (2, 6)]);
        assert_eq!(seen(&row[..row.len() - 1]), [(1, 5)]);

        let mut broken = close(1, Some(7));
        *broken.last_mut().unwrap() = b'!';
        let other = PauseConsumer { consumer_id: 1 }.encode(9).to_vec();
        let mixed = [broken, close(1, Some(8)), other, close(1, Some(9))].concat();
        assert_eq!(seen(&mixed), [(1, 8)]);
    }
}
