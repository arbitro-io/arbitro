//! Crons. They live as long as a connection that takes part in them.

use arbitro_proto::action::Action;
use arbitro_proto::error::ErrorCode;
use arbitro_proto::validate::{validate_name, MAX_NAME_LEN};
use arbitro_proto::wire::cron::{decode_create_cron, decode_cron_ack};

use super::{Answer, Reply, Request};
use crate::cron::CronRefused;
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
    let created = request.service.crons.create(asked, conn_id);
    if created != Ok(true) {
        registry.release_quota(conn_id, QuotaKind::Cron);
    }
    match created {
        Ok(_) => Ok(Reply::Done(0)),
        Err(why) => {
            tracing::warn!(conn_id, ?why, "create_cron failed");
            Err(match why {
                CronRefused::Schedule(_) => ErrorCode::InvalidSchedule,
                CronRefused::Full => ErrorCode::InternalError,
            })
        }
    }
}

/// Workers share a cron by name, so each one that stops it after the first
/// finds it gone. Like DeleteMessage, that is an answer and not an error.
pub(super) fn delete(request: &Request<'_>) -> Answer {
    let workers = request.service.crons.delete(request.body());
    for &conn_id in workers.iter().flatten() {
        request.service.registry.release_quota(conn_id, QuotaKind::Cron);
    }
    Ok(Reply::Done(u64::from(workers.is_some())))
}

pub(super) fn list(request: &Request<'_>) -> Answer {
    let crons = serde_json::to_vec(&request.service.crons.list());
    let crons = crons.map_err(|_| ErrorCode::InternalError)?;
    request.reply_with(Action::ListCrons, &crons)
}

pub(super) fn ack(request: &Request<'_>) -> Answer {
    let ack = decode_cron_ack(request.body()).ok_or(ErrorCode::BufferTooShort)?;
    if !ack.ok {
        tracing::warn!(conn_id = request.session.id, name = ?ack.name.escape_ascii(), "cron handler failed");
    }
    request.service.crons.ack(ack.name, request.session.id);
    Ok(Reply::Nothing)
}
