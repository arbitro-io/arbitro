//! What a frame asks for, by its action.
//!
//! `connection` read it whole, after the HELLO. Here it is carried out and
//! answered, one after the other for each connection.
//!
//! * `publish` — storing messages.
//! * `acks` — acks, nacks, and how far a consumer got.
//! * `subscribe` — opening and closing subscriptions.
//! * `manage` — streams and consumers.
//! * `cron` — crons.

mod acks;
mod cron;
mod manage;
mod publish;
mod subscribe;

use bytes::Bytes;
use zerocopy::{FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned};

use arbitro_engine_v2::types::{ConsumerId, StreamId};
use arbitro_proto::action::Action;
use arbitro_proto::error::ErrorCode;
use arbitro_proto::v2::cold::{ColdBody, MAX_COLD_BODY_BYTES};
use arbitro_proto::v2::egress::rep_frame::{RepErrFrame, RepOkFrame};
use arbitro_proto::v2::header::{Header, HEADER_SIZE};

use super::connection::Service;
use crate::auth::Permission;
use crate::common::{NameRegistry, Session};
use crate::shard::handle::SendError;
use crate::shard::{ShardHandle, ShardRouter};

/// What a `RepOk` says, a `RepError`, or `None`: it needs no answer, or has
/// one of another kind already.
type Answer = Result<Option<u64>, ErrorCode>;

/// The peer does not speak this protocol. It is hung up on.
pub(super) struct Malformed;

struct Request<'a> {
    session: &'a Session,
    service: &'a Service,
    /// All of it, with its header.
    frame: &'a Bytes,
    /// What the client knows it by.
    seq: u64,
}

/// Where a consumer is.
struct Consumer<'a> {
    id: ConsumerId,
    stream: StreamId,
    shard: &'a ShardHandle,
}

impl<'a> Request<'a> {
    fn router(&self) -> &'a ShardRouter {
        &self.service.router
    }

    fn names(&self) -> &'a NameRegistry {
        self.router().names()
    }

    /// `None`: it was never there, or is gone.
    fn consumer(&self, id: u32) -> Option<Consumer<'a>> {
        let id = ConsumerId(id);
        let stream = self.names().consumer_stream(id)?;
        Some(Consumer { id, stream, shard: self.router().shard_for(stream) })
    }

    fn body(&self) -> &'a [u8] {
        &self.frame[HEADER_SIZE..]
    }

    /// The frame as what its action says it is.
    fn whole<T>(&self) -> Result<&'a T, ErrorCode>
    where
        T: FromBytes + KnownLayout + Immutable + Unaligned + ?Sized,
    {
        T::ref_from_bytes(self.frame).map_err(|_| ErrorCode::BufferTooShort)
    }

    /// The JSON body, or `broken`.
    fn cold<T: ColdBody>(&self, broken: ErrorCode) -> Result<T, ErrorCode> {
        T::decode_body(self.body()).map_err(|_| broken)
    }

    /// Answer with more than an [`Answer`] can say.
    fn send(&self, frame: &(impl IntoBytes + Immutable)) -> Answer {
        self.session.send(whole_of(frame));
        Ok(None)
    }

    fn send_body(&self, action: Action, body: &[u8]) -> Answer {
        let header = Header::new(action.as_u16(), body.len() as u32, self.seq);
        self.session.send([header.as_bytes(), body].concat().into());
        Ok(None)
    }
}

fn whole_of(frame: &(impl IntoBytes + Immutable)) -> Bytes {
    Bytes::copy_from_slice(frame.as_bytes())
}

fn shard_down(_: SendError) -> ErrorCode {
    ErrorCode::InternalError
}

/// Carry out one frame. Whatever `Session::send` cannot queue ends the
/// connection, so nobody waits for an answer that is lost.
pub(super) async fn dispatch(
    session: &Session,
    frame: Bytes,
    service: &Service,
) -> Result<(), Malformed> {
    let (header, body) = Header::ref_from_prefix(&frame).map_err(|_| Malformed)?;
    let (action, seq) = (Action::from_u16(header.action.get()), header.seq.get());
    tracing::trace!(conn_id = session.id, seq, ?action, "dispatch");
    let request = Request { session, service, frame: &frame, seq };
    let answer = match action {
        // Only a message may be as large as a frame.
        Some(action) if body.len() > MAX_COLD_BODY_BYTES && !action.is_publish() => {
            Err(ErrorCode::InvalidLength)
        }
        Some(action) if !session.may(needed(action)) => Err(ErrorCode::PermissionDenied),
        Some(action) => carry_out(action, &request).await,
        None => Err(ErrorCode::UnknownAction),
    };
    match answer {
        Ok(None) => {}
        Ok(Some(reference)) => {
            session.send(whole_of(&RepOkFrame::new(seq, reference)));
        }
        Err(code) => {
            session.send(whole_of(&RepErrFrame::new(seq, seq, code.as_u16())));
            if matches!(code, ErrorCode::UnknownAction | ErrorCode::Unimplemented) {
                return Err(Malformed);
            }
        }
    }
    Ok(())
}

/// What a user has to be allowed for it. `None`: everybody who got in may.
fn needed(action: Action) -> Option<Permission> {
    match action {
        Action::Publish
        | Action::PublishBatch
        | Action::PublishWithReply
        | Action::PublishDelayed => Some(Permission::Publish),

        Action::Ack
        | Action::AckTerm
        | Action::BatchAck
        | Action::Nack
        | Action::BatchNack
        | Action::AckStateReq
        | Action::AckBatch
        | Action::Subscribe
        | Action::SubscribeBatch
        | Action::Unsubscribe
        | Action::CreateConsumer
        | Action::DeleteConsumer
        | Action::PauseConsumer
        | Action::ResumeConsumer
        | Action::CreateCron
        | Action::DeleteCron
        | Action::CronAck => Some(Permission::Consume),

        Action::GetStream
        | Action::ListStreams
        | Action::GetConsumer
        | Action::ListConsumers
        | Action::ConsumerStats
        | Action::ListCrons
        | Action::Ping
        | Action::Pong
        | Action::Auth
        | Action::Disconnect => None,

        // Streams, and whatever is added without a thought about this.
        _ => Some(Permission::Admin),
    }
}

async fn carry_out(action: Action, request: &Request<'_>) -> Answer {
    let (frame, router) = (request.frame, request.router());
    match action {
        Action::Publish => publish::publish(frame, router).map(Some),
        Action::PublishBatch => publish::publish_batch(frame, router).map(Some),
        Action::PublishWithReply => publish::publish_with_reply(frame, router).map(Some),
        Action::PublishDelayed => publish::publish_delayed(frame, router).map(Some),

        Action::Ack => acks::ack(request).await,
        Action::AckTerm => acks::ack_term(request).await,
        Action::BatchAck => acks::batch_ack(request).await,
        Action::Nack => acks::nack(request).await,
        Action::BatchNack => acks::batch_nack(request).await,
        Action::AckStateReq => acks::state(request).await,
        Action::AckBatch => acks::answered_batch(request).await,

        Action::Subscribe => subscribe::subscribe(request).await,
        Action::SubscribeBatch => subscribe::subscribe_batch(request).await,
        Action::Unsubscribe => subscribe::unsubscribe(request).await,

        Action::CreateStream => manage::create_stream(request).await,
        Action::DeleteStream => manage::delete_stream(request).await,
        Action::GetStream => manage::get_stream(request),
        Action::PurgeStream => manage::purge_stream(request).await,
        Action::DrainSubject => manage::drain_subject(request).await,
        Action::DeleteMessage => manage::delete_message(request).await,
        Action::ListStreams => manage::list_streams(request).await,

        Action::CreateConsumer => manage::create_consumer(request).await,
        Action::DeleteConsumer => manage::delete_consumer(request).await,
        Action::GetConsumer => manage::get_consumer(request),
        Action::ListConsumers => manage::list_consumers(request).await,
        Action::ConsumerStats => manage::consumer_stats(request).await,
        Action::PauseConsumer => manage::pause_consumer(request).await,
        Action::ResumeConsumer => manage::resume_consumer(request).await,

        Action::CreateCron => cron::create(request),
        Action::DeleteCron => cron::delete(request),
        Action::ListCrons => cron::list(request),
        Action::CronAck => cron::ack(request),

        Action::Ping => request.send(&Header::new(Action::Pong.as_u16(), 0, 0)),
        // It was heard, which is all a Ping asks for.
        Action::Pong => Ok(None),
        // A client with a token at a broker that wants none. Where one is
        // wanted, the handshake took it.
        Action::Auth => Ok(None),
        // `connection` ends it, as it does whichever way a connection ends.
        Action::Disconnect => {
            request.session.close();
            Ok(None)
        }
        // L1/L2: actions of older or newer clients, and the broker's own.
        _ => Err(ErrorCode::Unimplemented),
    }
}
