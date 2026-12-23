//! Stream / consumer admin API: one round-trip each, through
//! [`Inner::request`].
//!
//! Reply payloads are returned as raw `Bytes`; higher-level decoders
//! (StreamInfo etc.) live in the engine crate and can be applied by
//! callers as needed.

pub use arbitro_proto::v2::manager::SubjectLimit;

use arbitro_proto::error::ProtoError;

use crate::error::{ClientError, RequestResult};
use crate::state::Inner;
use crate::transport::encode::{
    encode_consumer_stats_v2, encode_create_consumer_v2, encode_create_stream_v2,
    encode_delete_consumer_v2, encode_delete_message_v2, encode_delete_stream_v2,
    encode_drain_subject_v2, encode_get_consumer_v2, encode_get_stream_v2,
    encode_list_consumers_v2, encode_list_streams_v2, encode_pause_consumer_v2,
    encode_purge_stream_v2, encode_resume_consumer_v2,
};

/// The number a reply carries: an id, a seq or a count.
pub(crate) fn number_in(reply: &[u8]) -> Result<u64, ClientError> {
    let number = reply.first_chunk().copied().map(u64::from_le_bytes);
    let too_short = ProtoError::BufferTooShort { need: 8, have: reply.len() as u32 };
    number.ok_or(ClientError::Proto(too_short))
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn create_stream(
    inner: &Inner,
    name: &[u8],
    filter: &[u8],
    max_msgs: u64,
    max_bytes: u64,
    max_age_secs: u64,
    replicas: u8,
    journal_kind: u8,
    retention: u8,
    discard: u8,
    idempotency_window_ms: u32,
) -> RequestResult {
    let seq = inner.seq_alloc.next();
    let frame = encode_create_stream_v2(
        seq,
        name,
        filter,
        max_msgs,
        max_bytes,
        max_age_secs,
        replicas,
        journal_kind,
        retention,
        discard,
        idempotency_window_ms,
    );
    inner.request(seq, frame).await
}

pub(crate) async fn delete_stream(inner: &Inner, name: &[u8]) -> RequestResult {
    let seq = inner.seq_alloc.next();
    inner.request(seq, encode_delete_stream_v2(seq, name)).await
}

pub(crate) async fn get_stream(inner: &Inner, name: &[u8]) -> RequestResult {
    let seq = inner.seq_alloc.next();
    inner.request(seq, encode_get_stream_v2(seq, name)).await
}

pub(crate) async fn purge_stream(inner: &Inner, name: &[u8]) -> RequestResult {
    let seq = inner.seq_alloc.next();
    inner.request(seq, encode_purge_stream_v2(seq, name)).await
}

pub(crate) async fn drain_subject(inner: &Inner, name: &[u8], subject: &[u8]) -> RequestResult {
    let seq = inner.seq_alloc.next();
    let frame = encode_drain_subject_v2(seq, name, subject);
    inner.request(seq, frame).await
}

pub(crate) async fn delete_message(inner: &Inner, name: &[u8], msg_seq: u64) -> RequestResult {
    let seq = inner.seq_alloc.next();
    let frame = encode_delete_message_v2(seq, name, msg_seq);
    inner.request(seq, frame).await
}

pub(crate) async fn list_streams(inner: &Inner, offset: u32, limit: u32) -> RequestResult {
    let seq = inner.seq_alloc.next();
    let frame = encode_list_streams_v2(seq, offset, limit);
    inner.request(seq, frame).await
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn create_consumer(
    inner: &Inner,
    stream_id: u32,
    name: &[u8],
    group: &[u8],
    subject: &[u8],
    max_inflight: u16,
    ack_policy: u8,
    deliver_policy: u8,
    deliver_mode: u8,
    ack_wait_ms: u32,
    start_seq: u64,
    subject_limits: &[SubjectLimit<'_>],
) -> RequestResult {
    let seq = inner.seq_alloc.next();
    let frame = encode_create_consumer_v2(
        seq,
        stream_id,
        name,
        group,
        subject,
        max_inflight,
        ack_policy,
        deliver_policy,
        deliver_mode,
        ack_wait_ms,
        start_seq,
        subject_limits,
    );
    inner.request(seq, frame).await
}

pub(crate) async fn delete_consumer(inner: &Inner, consumer_id: u32) -> RequestResult {
    let seq = inner.seq_alloc.next();
    let frame = encode_delete_consumer_v2(seq, consumer_id);
    inner.request(seq, frame).await
}

pub(crate) async fn consumer_stats(inner: &Inner, consumer_id: u32) -> RequestResult {
    let seq = inner.seq_alloc.next();
    let frame = encode_consumer_stats_v2(seq, consumer_id);
    inner.request(seq, frame).await
}

pub(crate) async fn pause_consumer(inner: &Inner, consumer_id: u32) -> RequestResult {
    let seq = inner.seq_alloc.next();
    let frame = encode_pause_consumer_v2(seq, consumer_id);
    inner.request(seq, frame).await
}

pub(crate) async fn resume_consumer(inner: &Inner, consumer_id: u32) -> RequestResult {
    let seq = inner.seq_alloc.next();
    let frame = encode_resume_consumer_v2(seq, consumer_id);
    inner.request(seq, frame).await
}

pub(crate) async fn get_consumer(inner: &Inner, stream_id: u32, name: &[u8]) -> RequestResult {
    let seq = inner.seq_alloc.next();
    let frame = encode_get_consumer_v2(seq, stream_id, name);
    inner.request(seq, frame).await
}

pub(crate) async fn list_consumers(
    inner: &Inner,
    stream_id: u32,
    offset: u32,
    limit: u32,
) -> RequestResult {
    let seq = inner.seq_alloc.next();
    let frame = encode_list_consumers_v2(seq, stream_id, offset, limit);
    inner.request(seq, frame).await
}
