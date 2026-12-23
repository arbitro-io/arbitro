//! Publish frames: decode, admit into the stream, store.
//!
//! Every publish is stored whole or refused whole, and its msg_ids count as
//! seen only if it was stored: a client must be able to retry a refusal.

use std::io::ErrorKind;

use arbitro_common::name_registry::PublishRules;
use arbitro_engine_v2::types::StreamId;
use arbitro_proto::error::ErrorCode;
use arbitro_proto::v2::header::entry_flag;
use arbitro_proto::v2::ingress::batch_pub_frame::{BatchPubFrame, MAX_BATCH_ENTRIES};
use arbitro_proto::v2::ingress::pub_delayed_frame::PubDelayedFrame;
use arbitro_proto::v2::ingress::pub_frame::PubFrame;
use arbitro_proto::v2::ingress::pub_with_reply::PubWithReplyFrame;
use arbitro_proto::wire::msg_headers::{
    encode_extended_payload, ExtendedPayload, HeadersBlock, HDR_MSG_ID,
};
use arbitro_store::flags::{HAS_HEADERS, HAS_REPLY_TO};
use arbitro_store::{EntryRef, StoreError};
use bytes::Bytes;
use smallvec::SmallVec;
use zerocopy::FromBytes;

use super::{Answer, Reply};
use crate::delayed::{stamp_now_ms, DelayedAppendError};
use crate::shard::idempotency::{idempotency_for_stream, stored_msg_id};
use crate::shard::router::ShardRouter;

/// The seq the publish got, or 0 when it has none yet (delayed).
type Outcome = Result<u64, ErrorCode>;

pub(super) fn publish(frame: &Bytes, server: &ShardRouter, wrapped: &mut Vec<u8>) -> Answer {
    let f = PubFrame::ref_from_bytes(frame).map_err(|_| ErrorCode::BufferTooShort)?;
    f.validate()?;
    let rules = rules_for(server, f.body.stream_id.get())?;

    let packed = f.header.entry_flags & entry_flag::HAS_HEADERS != 0;
    let msg_id = msg_id_of(f.msg_id(), f.payload(), packed);
    // Headers the client packed are stored as they came.
    let (payload, flags) = match packed {
        true => (f.payload(), HAS_HEADERS),
        false => with_msg_id(wrapped, f.payload(), msg_id),
    };
    let entry = entry_ref(rules.stream, f.subject(), payload, flags);
    let ids = [msg_id];
    admit(server, &rules, one_or_none(&ids), || append(server, &rules, &[entry]))
}

/// Stored as `[reply_len: u16 LE][reply_to][payload]`; the drain takes the
/// reply address off before it delivers.
pub(super) fn publish_with_reply(
    frame: &Bytes,
    server: &ShardRouter,
    wrapped: &mut Vec<u8>,
) -> Answer {
    let f = PubWithReplyFrame::ref_from_bytes(frame).map_err(|_| ErrorCode::BufferTooShort)?;
    f.validate()?;
    let rules = rules_for(server, f.body.stream_id.get())?;

    let reply_to = f.reply_to();
    wrapped.extend_from_slice(&(reply_to.len() as u16).to_le_bytes());
    wrapped.extend_from_slice(reply_to);
    wrapped.extend_from_slice(f.payload());
    let addressed = wrapped.len();
    let (payload, flags) = match f.msg_id() {
        [] => (&wrapped[..], 0),
        id => {
            wrapped.resize(addressed + wrapped_len(addressed, id), 0);
            let (addressed, all) = wrapped.split_at_mut(addressed);
            encode_extended_payload(all, addressed, &[(HDR_MSG_ID, id)]);
            (&all[..], HAS_HEADERS)
        }
    };
    let entry = entry_ref(rules.stream, f.subject(), payload, flags | HAS_REPLY_TO);
    let ids = [f.msg_id()];
    admit(server, &rules, one_or_none(&ids), || append(server, &rules, &[entry]))
}

pub(super) fn publish_batch(frame: &Bytes, server: &ShardRouter, wrapped: &mut Vec<u8>) -> Answer {
    let f = BatchPubFrame::ref_from_bytes(frame).map_err(|_| ErrorCode::BufferTooShort)?;
    // B3: the iterator stops at the first entry whose lengths do not add up,
    // so a short count means a malformed frame. Checked before storing any.
    let count = f.body.count.get();
    if count > MAX_BATCH_ENTRIES || f.iter().count() != count as usize {
        return Err(ErrorCode::InvalidEntryCount);
    }
    let rules = rules_for(server, f.body.stream_id.get())?;

    // One flag for the whole batch: every payload was packed by the client.
    let packed = f.header.entry_flags & entry_flag::HAS_HEADERS != 0;
    for v in f.iter().filter(|v| !packed && !v.msg_id().is_empty()) {
        wrap(wrapped, v.payload(), v.msg_id());
    }
    let mut wrapped = &wrapped[..];
    let entries: SmallVec<[EntryRef<'_>; 16]> = f
        .iter()
        .map(|v| {
            let (payload, flags) = match v.msg_id() {
                _ if packed => (v.payload(), HAS_HEADERS),
                [] => (v.payload(), 0),
                id => {
                    let own;
                    (own, wrapped) = wrapped.split_at(wrapped_len(v.payload().len(), id));
                    (own, HAS_HEADERS)
                }
            };
            entry_ref(rules.stream, v.subject(), payload, flags)
        })
        .collect();

    let mut ids: SmallVec<[&[u8]; 16]> = SmallVec::new();
    if rules.window_ms > 0 {
        let found = f.iter().map(|v| msg_id_of(v.msg_id(), v.payload(), packed));
        ids.extend(found.filter(|id| !id.is_empty()));
    }
    admit(server, &rules, &ids, || append(server, &rules, &entries))
}

/// Everything is checked now, against what the stream holds now: a message
/// accepted here is stored when it is due, however full the stream is by then.
/// Its msg_id is taken from now.
pub(super) fn publish_delayed(
    frame: &Bytes,
    server: &ShardRouter,
    wrapped: &mut Vec<u8>,
) -> Answer {
    let f = PubDelayedFrame::ref_from_bytes(frame).map_err(|_| ErrorCode::BufferTooShort)?;
    f.validate()?;
    let wire_stream = f.body.stream_id.get();
    let rules = rules_for(server, wire_stream)?;

    let (payload, flags) = with_msg_id(wrapped, f.payload(), f.msg_id());
    let entry = entry_ref(rules.stream, f.subject(), payload, flags);
    let ids = [f.msg_id()];
    let ids = one_or_none(&ids);
    if f.delay_ms() == 0 {
        return admit(server, &rules, ids, || append(server, &rules, &[entry]));
    }

    let now_ms = stamp_now_ms();
    let entry = EntryRef {
        // A wire u64: wrapping would yield a time in the past.
        deliver_at_ms: now_ms.checked_add(f.delay_ms()).ok_or(ErrorCode::InvalidLength)?,
        ..entry
    };
    admit(server, &rules, ids, || {
        server.check_append(rules.stream, &rules.quota, &entry).map_err(store_refusal)?;
        let mut journal = server.delayed().lock();
        // Whoever deletes a stream forgets what waits for it under this lock.
        if server.names().stream_seq(wire_stream) != Some(rules.stream) {
            return Err(ErrorCode::StreamNotFound);
        }
        journal.append(now_ms, &entry).map_err(delayed_refusal)?;
        Ok(0)
    })
}

fn rules_for(server: &ShardRouter, wire_stream: u32) -> Result<PublishRules, ErrorCode> {
    let rules = server.names().publish_rules(wire_stream);
    rules.ok_or(ErrorCode::StreamNotFound)
}

/// Record the msg_ids, then `store`. The stream's tracker stays locked for
/// both: a duplicate that arrives meanwhile is only called one if the first
/// was stored.
#[inline]
fn admit(
    server: &ShardRouter,
    rules: &PublishRules,
    ids: &[&[u8]],
    store: impl FnOnce() -> Outcome,
) -> Answer {
    if rules.window_ms == 0 || ids.is_empty() {
        return store().map(Reply::Done);
    }
    let tracker = idempotency_for_stream(server.idempotency_for(rules.stream), rules.stream);
    let mut tracker = tracker.lock();
    tracker.record_all(rules.stream, ids, rules.window_ms, server.now_ms())?;
    let outcome = store();
    if outcome.is_err() {
        tracker.forget_all(rules.stream, ids);
    }
    outcome.map(Reply::Done)
}

#[inline]
fn append(server: &ShardRouter, rules: &PublishRules, entries: &[EntryRef<'_>]) -> Outcome {
    server.append(rules.stream, &rules.quota, entries).map_err(store_refusal)
}

fn store_refusal(e: StoreError) -> ErrorCode {
    match e {
        StoreError::Full => ErrorCode::StreamFull,
        StoreError::EntryTooLarge | StoreError::InvalidSubjectLength => ErrorCode::InvalidLength,
        // The store has said so already, once.
        StoreError::Io(ErrorKind::StorageFull) => ErrorCode::InternalError,
        StoreError::NotFound | StoreError::Io(_) => {
            tracing::error!(error = %e, "publish: the store refused an append");
            ErrorCode::InternalError
        }
    }
}

fn delayed_refusal(e: DelayedAppendError) -> ErrorCode {
    match e {
        DelayedAppendError::DelayTooLarge => ErrorCode::InvalidLength,
        DelayedAppendError::TooManyPending => ErrorCode::StreamFull,
        DelayedAppendError::Io(e) => {
            tracing::error!(error = %e, "delayed journal append failed");
            ErrorCode::InternalError
        }
    }
}

#[inline]
fn entry_ref<'a>(stream: StreamId, subject: &'a [u8], payload: &'a [u8], flags: u8) -> EntryRef<'a> {
    EntryRef {
        stream_id: stream.raw(),
        subject,
        payload,
        flags,
        deliver_at_ms: 0,
    }
}

#[inline]
fn one_or_none<'a, 'b>(id: &'a [&'b [u8]; 1]) -> &'a [&'b [u8]] {
    &id[..usize::from(!id[0].is_empty())]
}

/// The id from the frame's own field, else from the headers the client packed.
#[inline]
fn msg_id_of<'a>(field: &'a [u8], payload: &'a [u8], packed: bool) -> &'a [u8] {
    if !field.is_empty() || !packed {
        return field;
    }
    stored_msg_id(HAS_HEADERS, payload).unwrap_or(&[])
}

/// The payload to store and its flag. A msg_id travels in the headers, where
/// a restart finds it to rebuild the dedup window.
#[inline]
fn with_msg_id<'a>(
    wrapped: &'a mut Vec<u8>,
    payload: &'a [u8],
    msg_id: &[u8],
) -> (&'a [u8], u8) {
    if msg_id.is_empty() {
        return (payload, 0);
    }
    wrap(wrapped, payload, msg_id);
    (wrapped, HAS_HEADERS)
}

/// Behind what is there already.
#[inline]
fn wrap(wrapped: &mut Vec<u8>, payload: &[u8], msg_id: &[u8]) {
    let from = wrapped.len();
    wrapped.resize(from + wrapped_len(payload.len(), msg_id), 0);
    encode_extended_payload(&mut wrapped[from..], payload, &[(HDR_MSG_ID, msg_id)]);
}

#[inline]
fn wrapped_len(payload: usize, msg_id: &[u8]) -> usize {
    ExtendedPayload::wire_size(payload, HeadersBlock::section_size(&[(HDR_MSG_ID, msg_id)]))
}
