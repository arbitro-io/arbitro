//! Crons. They live as long as a connection that takes part in them.

use arbitro_proto::action::Action;
use arbitro_proto::error::ErrorCode;
use arbitro_proto::validate::{validate_name, MAX_NAME_LEN};
use arbitro_proto::wire::cron::{decode_create_cron, decode_cron_ack, CreateCronBody};
use bytes::Bytes;

use super::{Answer, Request};
use crate::transport::registry::QuotaKind;

pub(super) fn create(request: &Request<'_>) -> Answer {
    let asked = decode_create_cron(request.body()).map_err(|_| ErrorCode::InternalError)?;
    // Names and schedules are encoded with u16 lengths downstream.
    let tz = asked.tz.as_ref().map_or(0, String::len);
    let fits = asked.every.len() <= MAX_NAME_LEN && tz <= MAX_NAME_LEN;
    if !fits || validate_name(asked.name.as_bytes()).is_err() {
        return Err(ErrorCode::InvalidLength);
    }
    // SEC-6: of one connection.
    let (registry, conn_id) = (&request.service.registry, request.session.id);
    if !registry.check_and_incr_quota(conn_id, QuotaKind::Cron) {
        return Err(ErrorCode::InternalError);
    }
    let CreateCronBody { name, every, tz, timeout_ms, overlap } = asked;
    let key = Bytes::copy_from_slice(name.as_bytes());
    let created = request.service.crons.create(key, &every, tz, timeout_ms, overlap, conn_id);
    if let Err(why) = created {
        registry.release_quota(conn_id, QuotaKind::Cron);
        tracing::warn!(conn_id, name, why, "create_cron failed");
        return Err(ErrorCode::InternalError);
    }
    Ok(Some(0))
}

/// Workers share a cron by name, so each one that stops it after the first
/// finds it gone. Like DeleteMessage, that is an answer and not an error.
pub(super) fn delete(request: &Request<'_>) -> Answer {
    let existed = request.service.crons.delete(request.body());
    Ok(Some(u64::from(existed)))
}

pub(super) fn list(request: &Request<'_>) -> Answer {
    let crons = serde_json::to_vec(&request.service.crons.list());
    let crons = crons.map_err(|_| ErrorCode::InternalError)?;
    request.send_body(Action::ListCrons, &crons)
}

pub(super) fn ack(request: &Request<'_>) -> Answer {
    let ack = decode_cron_ack(request.body()).ok_or(ErrorCode::BufferTooShort)?;
    request.service.crons.ack(ack.name, ack.ok);
    Ok(None)
}
