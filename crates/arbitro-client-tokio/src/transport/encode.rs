//! The frames of the connection itself, and those that the sender packs.
//!
//! A publish is encoded in `publish::frames`, and a request to the broker is a
//! `ColdBody` that encodes itself.

use bytes::Bytes;
use zerocopy::IntoBytes;

use arbitro_proto::action::Action;
use arbitro_proto::v2::header::{flag, Header, HEADER_SIZE};
use arbitro_proto::v2::ingress::ack_frame::{AckFrame, BatchAckFrame};
use arbitro_proto::v2::ingress::ack_state::AckStateReqFrame;
use arbitro_proto::v2::ingress::hello::{HelloFrame, Role};
use arbitro_proto::v2::ingress::nack_frame::BatchNackFrame;

pub(crate) fn encode_hello_v2(role: Role) -> Bytes {
    let f = HelloFrame::new(role);
    Bytes::copy_from_slice(f.as_bytes())
}

/// The token as a raw body. Sent once per connection, right after Hello. The
/// broker answers only when it refuses it, so there is no seq to match.
pub(crate) fn encode_auth_v2(token: &[u8]) -> Bytes {
    let mut buf = Vec::with_capacity(HEADER_SIZE + token.len());
    let header = Header::new(Action::Auth.as_u16(), token.len() as u32, 0);
    buf.extend_from_slice(header.as_bytes());
    buf.extend_from_slice(token);
    Bytes::from(buf)
}

/// Ask how far a consumer is acked. The broker does not look at the
/// generation.
pub(crate) fn encode_ack_state_req_v2(seq: u64, consumer_id: u32) -> Bytes {
    let f = AckStateReqFrame::new(seq, consumer_id, 0);
    Bytes::copy_from_slice(f.as_bytes())
}

/// The ack of message `acked`, answered with whether it was in flight.
pub(crate) fn encode_asking_ack_v2(seq: u64, consumer_id: u32, acked: u64, sub_id: u32) -> Bytes {
    let mut f = AckFrame::new(seq, consumer_id, acked, sub_id);
    f.header = f.header.with_flags(flag::ACK_REQ);
    Bytes::copy_from_slice(f.as_bytes())
}

/// Entries are `(seq, sub_id)`.
#[inline]
pub(crate) fn encode_batch_ack_v2(seq: u64, consumer_id: u32, entries: &[(u64, u32)]) -> Bytes {
    let mut buf = vec![0u8; BatchAckFrame::wire_size(entries.len())];
    BatchAckFrame::encode_into(&mut buf, seq, consumer_id, entries);
    Bytes::from(buf)
}

/// Entries are `(seq, sub_id, delay_ms)`.
#[inline]
pub(crate) fn encode_batch_nack_v2(
    seq: u64,
    consumer_id: u32,
    entries: &[(u64, u32, u32)],
) -> Bytes {
    let mut buf = vec![0u8; BatchNackFrame::wire_size(entries.len())];
    BatchNackFrame::encode_into(&mut buf, seq, consumer_id, entries);
    Bytes::from(buf)
}
