//! Creating and deleting streams.

use arbitro_common::name_registry::StreamQuota;
use arbitro_engine_v2::catalog::StreamConfig;
use arbitro_engine_v2::common::wire_hash_32;
use arbitro_engine_v2::types::StreamId;
use arbitro_proto::config::{DiscardPolicy, RetentionPolicy};
use arbitro_proto::error::ErrorCode;
use arbitro_proto::v2::cold::CreateStream;
use arbitro_proto::validate::{validate_name, validate_subject};

use super::records::Record;
use super::rules::{stream_rules, Violation};
use super::{not_written, records, Applied, MetadataLog, Outcome};
use crate::common::NameRegistry;
use crate::shard::command::StreamLimits;
use crate::shard::ShardRouter;

pub(super) async fn create(
    router: &ShardRouter,
    log: &mut MetadataLog,
    asked: &CreateStream,
) -> Outcome {
    let CreateStream { name, filter, .. } = asked;
    // H1: before it takes an id. What gets in is echoed and indexed by.
    let nameable = validate_name(name).is_ok();
    if !nameable || !(filter.is_empty() || validate_subject(filter).is_ok()) {
        return Err(ErrorCode::InvalidLength);
    }
    let wire_id = wire_hash_32(name);
    let (id, new) = admit(router.names(), wire_id, name, filter)?;
    let created = establish(router, id, asked).await;
    let created = created.map_err(|_| ErrorCode::InternalError);
    let written = created.and_then(|()| {
        log.stream_created(id, records::create_stream(asked)).map_err(not_written)
    });
    if let Err(why) = written {
        go_back(router, log, wire_id, id).await;
        return Err(why);
    }
    if new {
        warn_of_no_effect(asked);
    }
    Ok(Applied { id: wire_id, new })
}

/// What a stream may ask for and does not get yet.
fn warn_of_no_effect(asked: &CreateStream) {
    let stream = String::from_utf8_lossy(&asked.name);
    if asked.replicas > 1 {
        let replicas = asked.replicas;
        tracing::warn!(%stream, replicas, "no replicas: a message stays on the node that takes it");
    }
    match RetentionPolicy::from_u8(asked.retention) {
        Some(RetentionPolicy::Interest) => {
            tracing::warn!(%stream, "retention `interest` is kept as `limits`: acks delete nothing");
        }
        None => tracing::warn!(%stream, retention = asked.retention, "no such retention, taken as 0"),
        Some(_) => {}
    }
    if DiscardPolicy::from_u8(asked.discard).is_none() {
        tracing::warn!(%stream, discard = asked.discard, "no such discard, taken as 0: `old`");
    }
}

/// Bring back a stream that was created before.
pub(super) async fn restore(
    router: &ShardRouter,
    asked: &CreateStream,
) -> Result<StreamId, String> {
    let names = router.names();
    let (id, _) = names.get_or_create_stream_named(wire_hash_32(&asked.name), &asked.name);
    if id.raw() >= NameRegistry::STREAM_COLLISION_SENTINEL {
        return Err("no id left for it".into());
    }
    names.set_stream_filter(id, &asked.filter);
    establish(router, id, asked).await?;
    Ok(id)
}

pub(super) async fn delete(
    router: &ShardRouter,
    log: &mut MetadataLog,
    name: &[u8],
    purge_disk: bool,
) -> Outcome {
    let wire_id = wire_hash_32(name);
    let id = router.names().stream_seq(wire_id).ok_or(ErrorCode::StreamNotFound)?;
    let consumers = router.names().consumers_for_stream(id);
    // Written first: one that is back after a restart would be empty.
    log.stream_deleted(id, &consumers, records::delete_stream(name)).map_err(not_written)?;
    let deleted = router.delete_stream(wire_id, purge_disk).await;
    deleted.map_err(|_| ErrorCode::InternalError)?;
    Ok(Applied { id: wire_id, new: false })
}

/// The id of the stream, and whether it is a new one.
fn admit(
    names: &NameRegistry,
    wire_id: u32,
    name: &[u8],
    filter: &[u8],
) -> Result<(StreamId, bool), ErrorCode> {
    // S3: the registry alone sees the streams of all shards.
    let (id, new) = names
        .get_or_create_stream_checked(
            wire_id,
            name,
            filter,
            stream_rules::on_create,
            stream_rules::on_recreate,
        )
        .map_err(Violation::wire_code)?;
    match id.raw() {
        NameRegistry::STREAM_SLOT_FULL_SENTINEL => Err(ErrorCode::StreamFull),
        // M7: another name with the same hash.
        NameRegistry::STREAM_COLLISION_SENTINEL => {
            let name = String::from_utf8_lossy(name);
            tracing::error!(wire_id, %name, "a stream of another name has its wire id, refused");
            Err(ErrorCode::StreamAlreadyExists)
        }
        _ => Ok((id, new)),
    }
}

/// Tell the shard, and what publishers go by. One that exists gets its limits
/// changed.
async fn establish(
    router: &ShardRouter,
    id: StreamId,
    asked: &CreateStream,
) -> Result<(), String> {
    let config = StreamConfig { id, name: asked.name.clone() };
    let limits = StreamLimits::from_wire(asked.max_age_secs, asked.retention);
    let taken = router.shard_for(id).create_stream(config, limits).await;
    if !taken.map_err(|e| e.to_string())? {
        return Err("its shard could not take it".into());
    }
    let CreateStream { max_msgs, max_bytes, discard, .. } = *asked;
    let quota = StreamQuota { max_msgs, max_bytes, discard };
    router.names().set_stream_settings(id, asked.idempotency_window_ms, asked.replicas, quota);
    Ok(())
}

/// After a refusal: back to what is written down.
async fn go_back(router: &ShardRouter, log: &MetadataLog, wire_id: u32, id: StreamId) {
    let back = match log.stream(id).and_then(records::read) {
        Some(Record::CreateStream(before)) => establish(router, id, &before).await.is_ok(),
        _ => router.delete_stream(wire_id, true).await.is_ok(),
    };
    if !back {
        tracing::error!(wire_id, "a refused change of a stream stays until the restart");
    }
}
