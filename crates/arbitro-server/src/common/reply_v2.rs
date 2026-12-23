//! v2 reply builders — `RepOkFrame` (24B) and `RepErrFrame` (32B).
//!
//! Zerocopy struct on the stack, `as_bytes()` slice passed to `send_inline`.
//!
//! `ref_seq` semantics mirror v1:
//! - CreateConsumer → consumer_id
//! - Publish        → first assigned sequence
//! - Others         → echo of the request `seq` (header.seq)

use arbitro_proto::error::ErrorCode;
use arbitro_proto::v2::egress::ack_state::{AckBatchRespFrame, AckStateRepFrame};
use arbitro_proto::v2::egress::rep_frame::{RepErrFrame, RepOkFrame};
use zerocopy::IntoBytes;

use crate::transport::ConnectionRegistry;

/// Send a v2 `RepOk`. `req_seq` is the request's `header.seq` being answered.
#[inline]
pub fn send_rep_ok_v2(registry: &ConnectionRegistry, conn_id: u64, req_seq: u64, ref_seq: u64) {
    let frame = RepOkFrame::new(req_seq, ref_seq);
    registry.send_inline(conn_id, frame.as_bytes());
}

/// Send a v2 `RepError`.
#[inline]
pub fn send_error_v2(registry: &ConnectionRegistry, conn_id: u64, req_seq: u64, code: ErrorCode) {
    let frame = RepErrFrame::new(req_seq, req_seq, code.as_u16());
    registry.send_inline(conn_id, frame.as_bytes());
}

/// Send a v2 `AckStateRep`.
#[inline]
#[allow(clippy::too_many_arguments)]
pub fn send_ack_state_rep_v2(
    registry: &ConnectionRegistry,
    conn_id: u64,
    req_seq: u64,
    consumer_id: u32,
    generation: u32,
    cursor: u64,
    low_seq: u64,
    high_seq: u64,
    status: u32,
) {
    let f = AckStateRepFrame::new(
        req_seq,
        consumer_id,
        generation,
        cursor,
        low_seq,
        high_seq,
        status,
    );
    registry.send_bytes(conn_id, bytes::Bytes::copy_from_slice(f.as_bytes()));
}

/// Send a v2 `AckBatchResp`.
#[inline]
#[allow(clippy::too_many_arguments)]
pub fn send_ack_batch_resp_v2(
    registry: &ConnectionRegistry,
    conn_id: u64,
    req_seq: u64,
    consumer_id: u32,
    new_cursor: u64,
    accepted: u32,
    ignored: u32,
    below_retention: u32,
    still_pending: u32,
    status: u32,
) {
    let f = AckBatchRespFrame::new(
        req_seq,
        consumer_id,
        new_cursor,
        accepted,
        ignored,
        below_retention,
        still_pending,
        status,
    );
    registry.send_bytes(conn_id, bytes::Bytes::copy_from_slice(f.as_bytes()));
}
