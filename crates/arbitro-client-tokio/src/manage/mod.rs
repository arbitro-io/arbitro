//! The part of [`Client`](crate::Client) that creates, looks up and deletes.
//!
//! One round-trip each. A reply comes back as the bytes that the broker sent.

use arbitro_proto::error::ProtoError;

use crate::error::ClientError;

pub(crate) mod consumers;
mod streams;

/// The number a reply carries: an id, a seq or a count.
pub(crate) fn number_in(reply: &[u8]) -> Result<u64, ClientError> {
    let number = reply.first_chunk().copied().map(u64::from_le_bytes);
    let too_short = ProtoError::BufferTooShort { need: 8, have: reply.len() as u32 };
    number.ok_or(ClientError::Proto(too_short))
}
