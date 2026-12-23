//! Consume API — `SubscriptionHandle`, `subscribe_async` and the batch form.

use std::future::Future;
use std::sync::atomic::Ordering;
use std::sync::Arc;

use tracing::warn;

use crate::consume::message::Message;
use crate::error::ClientError;
use crate::state::backlog::DeliveryRx;
use crate::state::subscriptions::Registration;
use crate::state::Held;
use crate::transport::encode::{encode_ack_state_req_v2, encode_sub_v2, encode_unsub_v2};
use crate::transport::frame::WriteFrame;

pub(crate) mod batcher;
pub mod demux;
pub mod message;

// ── SubscriptionHandle ────────────────────────────────────────────────────────

/// Handle to an active subscription.
///
/// Dropping the handle unregisters the subscription locally and tells the
/// broker to retire it, which requeues what was delivered and never acked.
pub struct SubscriptionHandle {
    rx: DeliveryRx,
    sub_id: u32,
    consumer_id: u32,
    inner: Arc<Held>,
}

impl std::fmt::Debug for SubscriptionHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SubscriptionHandle")
            .field("consumer_id", &self.consumer_id)
            .finish()
    }
}

impl SubscriptionHandle {
    /// Register the subscription locally, before the broker knows about it:
    /// deliveries can outrun the reply. Dropping the handle undoes it, so a
    /// refused, timed-out or cancelled subscribe leaves nothing behind.
    fn open(inner: &Arc<Held>, reg: Registration<'_>) -> Self {
        inner
            .metrics
            .active_subscriptions
            .fetch_add(1, Ordering::Relaxed);
        let (sub_id, consumer_id) = (reg.sub_id, reg.consumer_id);
        Self {
            rx: inner.subscriptions.register(reg),
            sub_id,
            consumer_id,
            inner: Arc::clone(inner),
        }
    }

    /// Receive the next delivered message.
    ///
    /// Returns `None` once the subscription is over and what it held has been
    /// taken: the client was closed, the connection is permanently lost, the
    /// consumer was deleted, or the broker refused to reopen the subscription
    /// after a reconnect.
    #[inline]
    pub async fn recv(&mut self) -> Option<Message> {
        self.rx.recv().await
    }

    /// Receive what is already here, up to `max` messages, appended to `out`.
    ///
    /// Waits only when there is nothing yet, so a consumer that keeps up sees
    /// batches of one and a consumer that falls behind sees them grow.
    /// Returns how many were added; `0` means the same as `None` from
    /// [`recv`](Self::recv) (or that `max` was `0`).
    #[inline]
    pub async fn recv_batch(&mut self, out: &mut Vec<Message>, max: usize) -> usize {
        self.rx.recv_many(out, max).await
    }
}

impl Drop for SubscriptionHandle {
    fn drop(&mut self) {
        // Retires THIS subscription; siblings on the same consumer keep
        // running, and the registry drops the consumer once the last one
        // goes. Nothing here has to sequence that.
        self.inner.subscriptions.remove(self.sub_id);
        self.inner
            .metrics
            .active_subscriptions
            .fetch_sub(1, Ordering::Relaxed);
        // Only a closed client refuses it, and there the broker retires every
        // binding of the connection by itself.
        let seq = self.inner.seq_alloc.next();
        let frame = encode_unsub_v2(seq, self.consumer_id, self.sub_id);
        let _ = self.inner.send_control(WriteFrame::Mono(frame));
    }
}

// ── subscribe_async ───────────────────────────────────────────────────────────

/// Register a subscription locally, then send a `SubFrame` to the broker
/// and await the `RepOk` reply.
///
/// Registration and encoding happen before the `async move` block, so the
/// returned future is `Send` and borrows nothing from the caller. The frame
/// and a later `Unsubscribe` share one ordered queue, so a subscribe that was
/// given up on can never reach the broker after the frame that undoes it.
pub(crate) fn subscribe_async(
    inner: Arc<Held>,
    stream_id: u32,
    consumer_id: u32,
    filter: &[u8],
    names: Option<(&str, &str)>,
) -> impl Future<Output = Result<SubscriptionHandle, ClientError>> + Send {
    let seq = inner.seq_alloc.next();
    // One id per subscription, not per consumer: several filtered subscriptions
    // on one consumer must not collapse onto a single broker binding.
    let subscription_id = inner.sub_id_alloc.next();
    let sub_body = encode_sub_v2(seq, 0, consumer_id, subscription_id, filter);

    // Resolve the durable dedup slot up front (cold path, sync). Only when a
    // store is configured AND the caller supplied the `(stream, consumer)`
    // names the key needs — the numeric consumer_id is ephemeral and unusable
    // as a durable key. A resolve error disables dedup for this subscription
    // rather than failing the subscribe.
    let slot = match (&inner.ack_store, names) {
        (Some(store), Some((stream, consumer))) => match store.slot(stream, consumer) {
            Ok(s) => Some(s),
            Err(e) => {
                inner
                    .metrics
                    .ackstore_errors
                    .fetch_add(1, Ordering::Relaxed);
                warn!(stream, consumer, error = %e, "ackstore: slot resolve failed; dedup disabled for this sub");
                None
            }
        },
        _ => None,
    };

    let has_slot = slot.is_some();
    let handle = SubscriptionHandle::open(
        &inner,
        Registration {
            consumer_id,
            stream_id,
            // Only the broker knows the consumer's mode, and the reply says
            // it. Until then: queue, so a message in that window reaches this
            // subscription and not its siblings.
            fanout: false,
            dedup: slot,
            sub_id: subscription_id,
            filter,
            frame: sub_body.clone(),
            opened_by: seq,
        },
    );

    async move {
        let body = inner.request(seq, sub_body).await?;
        // RepOk body: consumer_id in the low 32 bits, delivery mode in bit
        // 63. See `dispatch_v2::v2_subscribe`.
        if let Some(b) = body.first_chunk::<8>() {
            inner
                .subscriptions
                .set_fanout(consumer_id, u64::from_le_bytes(*b) >> 63 == 1);
        }
        // On-connect ackstore purge: the WAL may hold entries recorded by a
        // previous, dead session (its `AckBatchResp` never arrived, so
        // nothing confirmed them). Ask the broker for its authoritative ack
        // cursor ONCE, now that the subscribe is confirmed (the consumer
        // provably exists server-side); the `AckStateRep` handler in
        // `transport::reader` drops every WAL entry at or below that cursor.
        // Cold path — one 24 B frame per subscribe, nothing on the
        // delivery/ack hot path. Reconnects are covered separately by
        // `conn::session::replay_frames`.
        if has_slot {
            let req_seq = inner.seq_alloc.next();
            let generation = inner.ackrel.generation_of(consumer_id);
            let req = encode_ack_state_req_v2(req_seq, consumer_id, generation);
            inner.send_control(WriteFrame::Mono(req))?;
        }
        Ok(handle)
    }
}

// ── subscribe_batch_async ─────────────────────────────────────────────────────

/// One refused entry of a [`subscribe_batch_async`] call.
#[derive(Debug, Clone, Copy)]
pub struct SubscribeReject {
    /// Position in the slice the caller passed.
    pub index: usize,
    /// Wire error code — usually `InvalidSubscriptionFilter`.
    pub code: u16,
}

/// Outcome of a batched subscribe: what opened, and what did not.
///
/// A refusal is per entry, not all-or-nothing — rolling back accepted
/// bindings across shards would cost more than it buys — so the accepted
/// handles come back alongside the rejections rather than instead of them.
#[derive(Debug)]
pub struct SubscribeBatchOutcome {
    /// Handles for the accepted entries, in the order requested.
    pub accepted: Vec<SubscriptionHandle>,
    /// Refused entries, each naming its index in the request.
    pub rejected: Vec<SubscribeReject>,
}

/// Open N filtered subscriptions on `consumer_id` in ONE round-trip.
///
/// A hundred [`subscribe_async`] calls cost a hundred round-trips; the
/// broker's work per subscription is a filter check and a binding, so the
/// trip is nearly the whole cost. Every entry runs the same admission rules
/// as a single subscribe — the batch buys a trip, not a different contract.
///
/// An empty `filters` entry inherits the consumer's filter, exactly as a
/// single subscribe does. A whole-frame refusal (malformed, empty, over
/// 1024 entries) returns `Err`; per-entry refusals land in
/// [`SubscribeBatchOutcome::rejected`].
pub(crate) fn subscribe_batch_async(
    inner: Arc<Held>,
    stream_id: u32,
    consumer_id: u32,
    filters: Vec<Vec<u8>>,
) -> impl Future<Output = Result<SubscribeBatchOutcome, ClientError>> + Send {
    use arbitro_proto::v2::cold::{
        ColdBody, RepSubscribeBatch, Subscribe as SubscribeCold, SubscribeBatch,
    };

    let seq = inner.seq_alloc.next();
    // One id per entry, allocated here. The broker never invents one, which
    // is why a batch needs no per-entry correlation on the way back.
    let sub_ids: Vec<u32> = filters.iter().map(|_| inner.sub_id_alloc.next()).collect();

    let body = SubscribeBatch {
        entries: filters
            .iter()
            .zip(&sub_ids)
            .map(|(f, &sub_id)| SubscribeCold {
                consumer_id,
                subscription_id: sub_id,
                filters: if f.is_empty() {
                    Vec::new()
                } else {
                    vec![f.clone()]
                },
            })
            .collect(),
    }
    .encode(seq);

    // Each entry keeps a subscribe frame of its own to replay: replaying the
    // batch would reopen siblings that were dropped since, once per entry.
    let handles: Vec<_> = filters
        .iter()
        .zip(&sub_ids)
        .map(|(f, &sub_id)| {
            let reg = Registration {
                consumer_id,
                stream_id,
                fanout: false,
                dedup: None,
                sub_id,
                filter: f,
                frame: encode_sub_v2(inner.seq_alloc.next(), 0, consumer_id, sub_id, f),
                opened_by: seq,
            };
            SubscriptionHandle::open(&inner, reg)
        })
        .collect();

    async move {
        let reply = inner.request(seq, body).await?;
        let reply = RepSubscribeBatch::decode_body(&reply)
            .map_err(|_| ClientError::Proto(arbitro_proto::error::ProtoError::InvalidLength))?;

        inner
            .subscriptions
            .set_fanout(consumer_id, reply.fanout_consumers.contains(&consumer_id));

        let mut accepted = Vec::with_capacity(handles.len());
        let mut rejected = Vec::new();
        for (index, handle) in handles.into_iter().enumerate() {
            // The reply names only failures — this client allocated every id,
            // so an id absent from `errors` was accepted.
            match reply.errors.iter().find(|e| e.subscription_id == handle.sub_id) {
                Some(e) => rejected.push(SubscribeReject {
                    index,
                    code: e.code,
                }),
                None => accepted.push(handle),
            }
        }
        Ok(SubscribeBatchOutcome { accepted, rejected })
    }
}

