//! Opening and closing subscriptions.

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

/// In an answer, beside the id of the consumer: every connection of it gets
/// every message. The broker says so because the consumer may have been there
/// before, with another mode than the client asked for.
const FANOUT: u64 = 1 << 63;

pub(super) async fn subscribe(request: &Request<'_>) -> Answer {
    let asked = request.cold(ErrorCode::BufferTooShort)?;
    open(request, asked).await.map(Reply::Done)
}

/// N subscriptions in one round trip. One that is refused does not take the
/// others with it. The answer names only those, or, if there is nothing else
/// to say, why all of them were refused.
pub(super) async fn subscribe_batch(request: &Request<'_>) -> Answer {
    let SubscribeBatch { entries } = request.cold(ErrorCode::BufferTooShort)?;
    if entries.is_empty() || entries.len() > MAX_SUBSCRIBE_BATCH {
        return Err(ErrorCode::InvalidEntryCount);
    }
    let mut done = RepSubscribeBatch { ok: 0, errors: Vec::new(), fanout_consumers: Vec::new() };
    let mut seen = Vec::with_capacity(entries.len());
    for asked in entries {
        let subscription_id = asked.subscription_id;
        // The second would take the place of the first, and both be counted.
        let opened = match seen.contains(&subscription_id) {
            true => Err(ErrorCode::InvalidSubscriptionFilter),
            false => open(request, asked).await,
        };
        seen.push(subscription_id);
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

/// Returns the id of the consumer, with `FANOUT`.
async fn open(request: &Request<'_>, asked: Subscribe) -> Result<u64, ErrorCode> {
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
    let connection = ConnectionId(conn_id);
    let opened = consumer.shard.subscribe(config, connection, deliver_policy, start_seq).await;
    let refused = match opened {
        Ok(true) => {
            let fanout = if queue == QueueId(0) { FANOUT } else { 0 };
            return Ok(u64::from(consumer_id) | fanout);
        }
        Ok(false) => ErrorCode::ConsumerNotFound,
        Err(e) => shard_down(e),
    };
    if fresh {
        names.forget_subscription(conn_id, subscription_id);
    }
    Err(refused)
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
