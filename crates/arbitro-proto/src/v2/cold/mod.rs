//! Cold-path frames — serde-encoded bodies for management ops.
//!
//! ## Why a separate module
//!
//! `v2::ingress`, `v2::egress`, `v2::store` carry hot-path frames: publish,
//! ack, deliver. They are zerocopy DSTs because they fire millions of times
//! per second per shard. A 64 B `AckFrame` decoded zero-copy in ~3 ns.
//!
//! Management ops — create stream, list consumers, pause/resume, etc. —
//! fire 1–100 times per second on the busiest broker. The zerocopy
//! constraint costs ergonomics there: every optional field needs a
//! reserved byte, every list needs a hand-rolled iterator, every wire
//! evolution needs a versioned struct. The cost trade is wrong for
//! cold path.
//!
//! This module wraps cold bodies in `Header { action, msg_len, seq } +
//! serde_json(body)`. The 16 B `Header` stays untouched — same dispatcher
//! routing, same per-connection sequencing. Only the body changes from
//! a `#[repr(C)]` DST to a JSON document.
//!
//! ## Why serde_json (not bincode / postcard)
//!
//! - `serde_json` is already a workspace dep — no new crate
//! - TS / Python / Go clients decode with their stdlib `JSON.parse`, no
//!   hand-rolled binary codec
//! - Frames are 100s of bytes at most; the ~10 µs encode/decode is
//!   invisible at 1–100 ops/s
//! - `tcpdump` / `strace` of these frames is human-readable
//!
//! Hot-path frames stay zerocopy. This split is permanent.
//!
//! ## Adding a new cold frame
//!
//! Use the [`cold_body!`] macro. One line per type:
//!
//! ```ignore
//! cold_body! {
//!     Action::MyNewAction => pub struct MyNewBody {
//!         pub field_a: u32,
//!         pub field_b: Vec<u8>,
//!     },
//! }
//! ```
//!
//! This expands to: the struct with `#[derive(Serialize, Deserialize)]`,
//! and an `impl ColdBody` wiring the action. Nothing else.

use bytes::Bytes;
use serde::{de::DeserializeOwned, Serialize};

use crate::action::Action;
use crate::v2::header::{Header, HEADER_SIZE};

/// A cold-path frame body. The `encode` method wraps `self` in a v2
/// Header and serializes the body as JSON; `decode_body` parses the
/// reverse from the post-Header slice.
pub trait ColdBody: Serialize + DeserializeOwned {
    /// Wire action this body decodes as. The dispatcher uses
    /// `header.action` to pick the right `T::decode_body`.
    const ACTION: Action;

    /// Encode `self` as `Header + serde_json(self)`. Bytes are ready
    /// for `try_send` on a `WriteFrame::Mono`.
    fn encode(&self, seq: u64) -> Bytes {
        let body = serde_json::to_vec(self).expect("ColdBody serialize");
        let mut buf = Vec::with_capacity(HEADER_SIZE + body.len());
        let header = Header::new(Self::ACTION.as_u16(), body.len() as u32, seq);
        buf.extend_from_slice(zerocopy::IntoBytes::as_bytes(&header));
        buf.extend_from_slice(&body);
        Bytes::from(buf)
    }

    /// Decode the body slice (post-Header). The dispatcher slices
    /// `&frame[HEADER_SIZE..]` and hands it here.
    #[inline]
    fn decode_body(bytes: &[u8]) -> Result<Self, serde_json::Error> {
        serde_json::from_slice(bytes)
    }
}

/// Declare one or more cold-path body types in a single block.
///
/// Each entry produces a `#[derive(Serialize, Deserialize)]` struct
/// plus an `impl ColdBody` wired to the given `Action`. All fields are
/// public; the struct is `Debug + Clone`.
///
/// Example:
/// ```ignore
/// cold_body! {
///     Action::DeleteConsumer => pub struct DeleteConsumer { pub consumer_id: u32 },
///     Action::DeleteStream   => pub struct DeleteStream   { pub name: Vec<u8> },
/// }
/// ```
#[macro_export]
macro_rules! cold_body {
    (
        $(
            $action:expr => pub struct $name:ident {
                $( pub $field:ident : $ty:ty ),* $(,)?
            }
        ),+ $(,)?
    ) => {
        $(
            #[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
            pub struct $name {
                $( pub $field: $ty, )*
            }

            impl $crate::v2::cold::ColdBody for $name {
                const ACTION: $crate::action::Action = $action;
            }
        )+
    };
}

// ── Cold body types ──────────────────────────────────────────────────────
//
// Every management frame whose body is a plain struct lives here. Add new
// ones inside the single `cold_body!` block — keeps the wire surface and
// the action table in one place.

cold_body! {
    // ── Consumer lifecycle (Pause/Resume/Delete/Unsubscribe) ─────────
    //
    // Same shape — `consumer_id: u32`. The action discriminates the
    // semantics on the broker side. `Unsubscribe` lives in
    // `Action::Unsubscribe` (subscription family) but has identical
    // body, so we share the structure with a per-action newtype to
    // keep the dispatcher's match arms unambiguous.
    Action::PauseConsumer  => pub struct PauseConsumer  { pub consumer_id: u32 },
    Action::ResumeConsumer => pub struct ResumeConsumer { pub consumer_id: u32 },
    Action::DeleteConsumer => pub struct DeleteConsumer { pub consumer_id: u32 },
    // `subscription_id` names the one subscription to retire. Absent (older
    // clients) retires every subscription of the consumer on the connection.
    Action::Unsubscribe    => pub struct Unsubscribe    {
        pub consumer_id:     u32,
        pub subscription_id: Option<u32>,
    },

    // ── Stream lookup / lifecycle (by name) ──────────────────────────
    //
    // `name` carries the wire-side stream name (UTF-8 or arbitrary
    // bytes). `Vec<u8>` keeps the API agnostic to encoding.
    Action::DeleteStream => pub struct DeleteStream { pub name: Vec<u8> },
    Action::GetStream    => pub struct GetStream    { pub name: Vec<u8> },
    Action::PurgeStream  => pub struct PurgeStream  { pub name: Vec<u8> },

    // ── Consumer lookup (by (stream_id, name)) ───────────────────────
    Action::GetConsumer => pub struct GetConsumer {
        pub stream_id: u32,
        pub name:      Vec<u8>,
    },

    // ── DrainSubject (stream name + subject pattern) ─────────────────
    Action::DrainSubject => pub struct DrainSubject {
        pub name:    Vec<u8>,
        pub subject: Vec<u8>,
    },

    // ── DeleteMessage (tombstone single entry by seq) ───────────────
    Action::DeleteMessage => pub struct DeleteMessage {
        pub name: Vec<u8>,
        pub seq:  u64,
    },

    // ── Listing (pagination cursor) ──────────────────────────────────
    //
    // `stream_id == 0` on ListConsumers means "every stream", `limit == 0`
    // means all there are.
    Action::ListStreams => pub struct ListStreams {
        pub offset: u32,
        pub limit:  u32,
    },
    Action::ListConsumers => pub struct ListConsumers {
        pub stream_id: u32,
        pub offset:    u32,
        pub limit:     u32,
    },

    // ── ConsumerStats (one-off live pending-ack query) ───────────────
    Action::ConsumerStats => pub struct ConsumerStats {
        pub consumer_id: u32,
    },

    // ── CreateStream ─────────────────────────────────────────────────
    //
    // The zerocopy version had 40 B of fixed body + name + filter, with
    // every limit field present (and meaningless when not set). serde
    // lets us drop the noise: `Vec<u8>` for variable strings, defaults
    // for retention / discard / journal_kind so callers only write the
    // fields they care about.
    //
    // `idempotency_window_ms = 0` keeps the legacy semantics
    // (idempotency disabled — every publish is accepted, no dedup).
    Action::CreateStream => pub struct CreateStream {
        pub name:                  Vec<u8>,
        pub filter:                Vec<u8>,
        pub max_msgs:              u64,
        pub max_bytes:             u64,
        pub max_age_secs:          u64,
        pub replicas:              u8,
        pub journal_kind:          u8,
        pub retention:             u8,
        pub discard:               u8,
        pub idempotency_window_ms: u32,
    },

    // ── CreateConsumer ───────────────────────────────────────────────
    //
    // `subject_limits` is `Vec<(pattern, max_inflight)>` — was a
    // hand-rolled wire trailer with a u16 count and per-entry length
    // prefixes. The zerocopy version needed a custom `SubjectLimitIter`
    // to traverse; here it's just a `Vec`.
    //
    // Per-subject limits are only enforced with `ack_policy ==
    // AckPolicy::Explicit (1)`; the server silently drops them
    // otherwise. Same contract as before — the wire layout simplifies,
    // the semantics don't.
    Action::CreateConsumer => pub struct CreateConsumer {
        pub stream_id:      u32,
        pub name:           Vec<u8>,
        pub group:          Vec<u8>,
        pub subject:        Vec<u8>,
        pub max_inflight:   u16,
        pub ack_policy:     u8,
        pub deliver_policy: u8,
        pub deliver_mode:   u8,
        pub ack_wait_ms:    u32,
        pub start_seq:      u64,
        pub subject_limits: Vec<SubjectLimit>,
        pub max_nack:       Option<u32>,
    },

    // ── Subscribe ────────────────────────────────────────────────────
    //
    // The zerocopy `SubFrame` carried one filter. The engine has always
    // supported `SubscriptionConfig.filters: Vec<Vec<u8>>` per
    // subscription, but the wire only exposed a single filter slot.
    // This serde body unblocks that — clients can subscribe with a
    // `Vec<filter>` and the broker applies all of them as OR'd match
    // rules.
    //
    // `subscription_id == 0` means "use consumer_id as the subscription
    // id" (legacy behaviour — one subscription per consumer). Non-zero
    // values let a single consumer host multiple subscriptions in
    // parallel. Future work; today's dispatcher still collapses both
    // to consumer_id, but the field is on the wire so adding the
    // multi-sub path doesn't need a wire change.
    // NOTE: the field name IS the JSON key. TS, Go and C all send
    // `subscription_id`; renaming it here silently breaks them (serde finds
    // no key, the id arrives 0, and `has_its_own_id` rejects the subscribe).
    // Internal Rust structs are free to call it `sub_id` — this one is not.
    Action::Subscribe => pub struct Subscribe {
        pub consumer_id:     u32,
        pub subscription_id: u32,
        pub filters:         Vec<Vec<u8>>,
    },

    // ── SubscribeBatch ───────────────────────────────────────────────
    //
    // N subscriptions in one round-trip. An app that opens 100 filtered
    // subscriptions pays 100 round-trips today; the work per subscription
    // is trivial (validate the filter, register a binding) and the cost is
    // almost entirely the trip. Entries are plain `Subscribe` bodies, so
    // the batch decodes into exactly what the single-subscribe path
    // already validates — one code path, not two.
    //
    // Entries may name different consumers: `consumer_id` is per entry.
    //
    // Capped at `MAX_SUBSCRIBE_BATCH`; over that the broker answers a
    // single `RepError(TooManyEntries)` rather than a partial result.
    Action::SubscribeBatch => pub struct SubscribeBatch {
        pub entries: Vec<Subscribe>,
    },

    // ── RepSubscribeBatch ────────────────────────────────────────────
    //
    // Failures only. MQTT's SUBACK has to return a code per filter because
    // the server owns the subscription identity and the client can only
    // correlate positionally. Here the CLIENT allocated every id before
    // sending, so silence is a sufficient acknowledgement: any id not
    // named in `errors` was accepted. The common case (all good) is a
    // ~22 byte reply regardless of batch size.
    // `fanout_consumers` carries what bit 63 of the single-subscribe
    // `ref_seq` carries: which of these consumers deliver in fanout mode.
    // The broker owns that mode — a client that created a consumer which
    // already existed would otherwise trust the `deliver_mode` it sent and
    // silently skip its local fan-out. Deduplicated, so it is one entry in
    // the normal case of a batch bound to a single consumer.
    Action::RepSubscribeBatch => pub struct RepSubscribeBatch {
        pub ok:               u32,
        pub errors:           Vec<SubscribeReject>,
        pub fanout_consumers: Vec<u32>,
    },
}

/// Per-entry rejection inside [`RepSubscribeBatch`]. `code` is an
/// `ErrorCode` as u16 — `InvalidSubscriptionFilter` when the filter
/// escapes the consumer's slice or the id is taken, `ConsumerNotFound` when
/// the entry names a consumer that does not exist, `InvalidEntryCount` when
/// the connection has as many as it may.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct SubscribeReject {
    pub subscription_id: u32,
    pub code: u16,
}

/// Upper bound on `SubscribeBatch.entries`. Bounds the work one frame can
/// buy and keeps a hostile client from asking the broker to allocate an
/// unbounded binding set in a single dispatch.
pub const MAX_SUBSCRIBE_BATCH: usize = 1024;

/// Largest JSON body a management frame may carry. Every list one frame can
/// hold (filters, subject limits, batch entries) fits well inside it; the
/// 64 MiB frame limit exists for publish payloads, not for JSON to decode.
pub const MAX_COLD_BODY_BYTES: usize = 1 << 20;

/// Filters one subscription may declare.
pub const MAX_FILTERS_PER_SUBSCRIPTION: usize = 256;

/// Subject limits one consumer may declare. Also keeps the metadata
/// record's u16 count and pattern lengths exact.
pub const MAX_SUBJECT_LIMITS: usize = 1024;

/// Per-subject inflight cap. Carried inside `CreateConsumer.subject_limits`.
///
/// Empty `pattern` is rejected at dispatch time; wildcards (`*`, `>`)
/// are supported the same way they are in stream / consumer filters.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct SubjectLimit {
    pub pattern: Vec<u8>,
    pub limit: u32,
}

#[cfg(test)]
mod tests {
    use super::*;
    use zerocopy::FromBytes;

    /// TS, Go and C send Unsubscribe without `subscription_id`; it must still
    /// decode, as "every subscription of the consumer".
    #[test]
    fn an_unsubscribe_without_a_subscription_id_still_decodes() {
        let body = Unsubscribe::decode_body(br#"{"consumer_id":7}"#).expect("legacy body");
        assert_eq!(body.consumer_id, 7);
        assert_eq!(body.subscription_id, None);
    }

    /// Generic header invariant: every cold body roundtrips through
    /// `encode(seq) → Header parse → decode_body`. Done for one
    /// representative; the macro guarantees the rest follow.
    #[test]
    fn pause_roundtrip() {
        let original = PauseConsumer { consumer_id: 42 };
        let bytes = original.encode(99);
        let header = Header::ref_from_bytes(&bytes[..HEADER_SIZE]).unwrap();
        assert_eq!(header.action.get(), Action::PauseConsumer.as_u16());
        assert_eq!(header.seq.get(), 99);
        assert_eq!(header.msg_len.get() as usize, bytes.len() - HEADER_SIZE);
        let decoded = PauseConsumer::decode_body(&bytes[HEADER_SIZE..]).unwrap();
        assert_eq!(decoded.consumer_id, 42);
    }

    /// Tail-bearing body — confirms `Vec<u8>` survives encode/decode
    /// and the Header carries the correct action discriminator.
    #[test]
    fn drain_subject_roundtrip() {
        let original = DrainSubject {
            name: b"orders".to_vec(),
            subject: b"orders.eu.*".to_vec(),
        };
        let bytes = original.encode(1);
        let header = Header::ref_from_bytes(&bytes[..HEADER_SIZE]).unwrap();
        assert_eq!(header.action.get(), Action::DrainSubject.as_u16());
        let decoded = DrainSubject::decode_body(&bytes[HEADER_SIZE..]).unwrap();
        assert_eq!(decoded.name, b"orders");
        assert_eq!(decoded.subject, b"orders.eu.*");
    }

    /// Missing required fields surface as decode errors — guards
    /// against silently accepting partial bodies after a wire change.
    #[test]
    fn missing_required_field_is_an_error() {
        let body = br#"{}"#;
        let err = PauseConsumer::decode_body(body).unwrap_err();
        let msg = format!("{err}");
        assert!(msg.contains("consumer_id"), "msg = {msg}");
    }
}
