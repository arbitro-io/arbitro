//! The frames of a publish. What does not fit the protocol is refused here: on
//! the wire it would cost the whole connection.

use arbitro_proto::v2::header::{HEADER_SIZE, MAX_FRAME_BODY_BYTES};
use arbitro_proto::v2::ingress::pub_delayed_frame::PubDelayedFrame;
use arbitro_proto::v2::ingress::pub_frame::PubFrame;
use arbitro_proto::v2::ingress::pub_with_reply::PubWithReplyFrame;
use arbitro_proto::v2::ingress::{BatchPubFrame, BATCH_PUB_ENTRY_HEADER_SIZE};
use bytes::Bytes;

use crate::error::ClientError;
use crate::transport::frame::{WriteFrame, INLINE_CAP};

/// One message of a batch.
#[derive(Debug, Clone)]
pub struct BatchEntry<'a> {
    pub subject: &'a [u8],
    /// The broker stores a message with the same id once within the stream's
    /// idempotency window. Empty: it does not look.
    pub msg_id: &'a [u8],
    pub payload: Bytes,
}

impl<'a> BatchEntry<'a> {
    /// Without a `msg_id`.
    #[inline]
    pub fn new(subject: &'a [u8], payload: Bytes) -> Self {
        Self::with_msg_id(subject, &[], payload)
    }

    #[inline]
    pub fn with_msg_id(subject: &'a [u8], msg_id: &'a [u8], payload: Bytes) -> Self {
        Self {
            subject,
            msg_id,
            payload,
        }
    }
}

/// Subjects and ids travel behind a `u16` length: a longer one would be cut
/// there, and its tail read as whatever comes next in the frame.
#[inline]
fn fits_u16(what: &str, bytes: &[u8]) -> Result<(), ClientError> {
    if bytes.len() <= usize::from(u16::MAX) {
        return Ok(());
    }
    Err(ClientError::InvalidConfig(format!(
        "{what} is {} bytes, the protocol carries at most {}",
        bytes.len(),
        u16::MAX
    )))
}

/// A frame of `len` bytes that `encode` fills.
#[inline]
fn on_heap(len: usize, encode: impl FnOnce(&mut [u8])) -> Result<WriteFrame, ClientError> {
    if len > HEADER_SIZE + MAX_FRAME_BODY_BYTES {
        return Err(ClientError::InvalidConfig(format!(
            "the message takes {len} bytes, a frame carries at most {MAX_FRAME_BODY_BYTES}"
        )));
    }
    let mut buf = vec![0u8; len];
    encode(&mut buf);
    Ok(WriteFrame::Mono(Bytes::from(buf)))
}

/// Without an allocation up to [`INLINE_CAP`] bytes.
#[inline]
pub(super) fn single(
    seq: u64,
    stream_id: u32,
    entry_flags: u8,
    subject: &[u8],
    msg_id: &[u8],
    payload: &[u8],
) -> Result<WriteFrame, ClientError> {
    fits_u16("subject", subject)?;
    fits_u16("msg_id", msg_id)?;
    let len = PubFrame::wire_size(subject.len(), msg_id.len(), payload.len());
    let encode = |buf: &mut [u8]| {
        PubFrame::encode_into(buf, seq, stream_id, 0, entry_flags, subject, msg_id, payload);
    };
    if len > INLINE_CAP {
        return on_heap(len, encode);
    }
    let mut data = [0u8; INLINE_CAP];
    encode(&mut data[..len]);
    Ok(WriteFrame::Inline(data, len as u16))
}

pub(super) fn batch(
    seq: u64,
    stream_id: u32,
    entries: &[BatchEntry<'_>],
) -> Result<WriteFrame, ClientError> {
    let mut tail = 0;
    for e in entries {
        fits_u16("subject", e.subject)?;
        fits_u16("msg_id", e.msg_id)?;
        tail += BATCH_PUB_ENTRY_HEADER_SIZE + e.subject.len() + e.msg_id.len() + e.payload.len();
    }
    let count = entries.len() as u32;
    on_heap(BatchPubFrame::wire_size(tail), |buf| {
        let parts = entries.iter().map(|e| (e.subject, e.msg_id, &e.payload[..]));
        BatchPubFrame::encode_into_iter(buf, seq, stream_id, 0, 0, count, tail, parts);
    })
}

pub(super) fn delayed(
    seq: u64,
    stream_id: u32,
    subject: &[u8],
    msg_id: &[u8],
    payload: &[u8],
    delay_ms: u64,
) -> Result<WriteFrame, ClientError> {
    fits_u16("subject", subject)?;
    fits_u16("msg_id", msg_id)?;
    let len = PubDelayedFrame::wire_size(subject.len(), msg_id.len(), payload.len());
    on_heap(len, |buf| {
        PubDelayedFrame::encode_into(
            buf, seq, stream_id, 0, 0, subject, msg_id, payload, delay_ms,
        );
    })
}

pub(super) fn with_reply(
    seq: u64,
    stream_id: u32,
    subject: &[u8],
    reply_to: &[u8],
    msg_id: &[u8],
    payload: &[u8],
) -> Result<WriteFrame, ClientError> {
    fits_u16("subject", subject)?;
    fits_u16("reply_to", reply_to)?;
    fits_u16("msg_id", msg_id)?;
    let (subject_len, reply_len) = (subject.len(), reply_to.len());
    let len = PubWithReplyFrame::wire_size(subject_len, reply_len, msg_id.len(), payload.len());
    on_heap(len, |buf| {
        PubWithReplyFrame::encode_into(
            buf, seq, stream_id, 0, 0, subject, reply_to, msg_id, payload,
        );
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use arbitro_proto::action::Action;

    fn action_of(frame: &WriteFrame) -> u16 {
        let bytes = frame.as_slice();
        u16::from_le_bytes([bytes[0], bytes[1]])
    }

    #[test]
    fn a_small_message_takes_no_allocation_and_a_large_one_does() {
        let of = |len: usize| single(1, 42, 0, b"orders.created", &[], &vec![7; len]).unwrap();
        let (small, large) = (of(64), of(INLINE_CAP));
        assert!(matches!(small, WriteFrame::Inline(..)));
        assert!(matches!(large, WriteFrame::Mono(_)));
        for (frame, len) in [(small, 64), (large, INLINE_CAP)] {
            assert_eq!(action_of(&frame), Action::Publish.as_u16());
            assert_eq!(frame.as_slice().len(), PubFrame::wire_size(14, 0, len));
            assert!(frame.as_slice().ends_with(&vec![7; len]));
        }
    }

    #[test]
    fn a_batch_holds_every_message() {
        let payloads: [&'static [u8]; 3] = [b"p1", b"payload2", b"x"];
        let entries = payloads.map(|p| BatchEntry::new(b"a.b", Bytes::from_static(p)));
        let frame = batch(7, 1, &entries).unwrap();
        assert_eq!(action_of(&frame), Action::PublishBatch.as_u16());
        for p in payloads {
            assert!(frame.as_slice().windows(p.len()).any(|w| w == p));
        }
    }

    #[test]
    fn what_the_protocol_cannot_carry_is_refused() {
        let long = vec![b'a'; usize::from(u16::MAX) + 1];
        assert!(single(1, 1, 0, &long, &[], b"").is_err());
        assert!(single(1, 1, 0, b"a", &long, b"").is_err());
        assert!(with_reply(1, 1, b"a", &long, &[], b"").is_err());
        let huge = Bytes::from(vec![0; MAX_FRAME_BODY_BYTES]);
        assert!(single(1, 1, 0, b"a", &[], &huge).is_err());
        assert!(delayed(1, 1, b"a", &[], &huge, 5).is_err());
        assert!(batch(1, 1, &[BatchEntry::new(b"a", huge)]).is_err());
    }
}
