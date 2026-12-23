//! The part of [`Client`] that subscribes.
//!
//! A subscription is registered before its frame leaves, because deliveries
//! can outrun the reply. The frame and a later `Unsubscribe` share one ordered
//! queue: a subscribe that was given up on never reaches the broker after the
//! frame that undoes it.

use std::future::Future;
use std::sync::atomic::Ordering;
use std::sync::Arc;

use arbitro_proto::error::ProtoError;
use arbitro_proto::v2::cold::{ColdBody, RepSubscribeBatch, Subscribe, SubscribeBatch};
use tracing::warn;

use super::SubscriptionHandle;
use crate::ackstore::broker::cursor_request;
use crate::ackstore::SlotRef;
use crate::client::Client;
use crate::error::ClientError;
use crate::state::subscriptions::Registration;

/// A filter of [`Client::subscribe_batch`] that the broker refused.
#[derive(Debug, Clone, Copy)]
pub struct SubscribeReject {
    /// Its position in the filters of the call.
    pub index: usize,
    /// Wire error code, usually `InvalidSubscriptionFilter`.
    pub code: u16,
}

/// What became of the filters of a [`Client::subscribe_batch`].
#[derive(Debug)]
pub struct SubscribeBatchOutcome {
    /// Those that opened, in the order of the call.
    pub accepted: Vec<SubscriptionHandle>,
    pub rejected: Vec<SubscribeReject>,
}

fn body(consumer_id: u32, subscription_id: u32, filter: &[u8]) -> Subscribe {
    let filters = match filter {
        // The broker puts the filter of the consumer there.
        [] => Vec::new(),
        _ => vec![filter.to_vec()],
    };
    Subscribe {
        consumer_id,
        subscription_id,
        filters,
    }
}

impl Client {
    /// Subscribe to the messages of a consumer that match `filter`. An empty
    /// one is that of the consumer.
    pub fn subscribe(
        &self,
        stream_id: u32,
        consumer_id: u32,
        filter: &[u8],
    ) -> impl Future<Output = Result<SubscriptionHandle, ClientError>> + Send {
        self.open(stream_id, consumer_id, filter, None)
    }

    /// [`Client::subscribe`] that knows a message it acked before, also after
    /// a restart: such a one is acked again and not handed to you.
    ///
    /// The client needs an [`ackstore`](crate::ackstore), see
    /// [`ClientConfig::ack_store`](crate::ClientConfig::ack_store). Without
    /// one this is [`Client::subscribe`].
    ///
    /// The names have to be those that the stream and the consumer were
    /// created with: the store goes by them, as a consumer that is deleted and
    /// created again gets another id.
    pub fn subscribe_dedup<'a>(
        &self,
        stream_name: &'a str,
        consumer_name: &'a str,
        stream_id: u32,
        consumer_id: u32,
        filter: &'a [u8],
    ) -> impl Future<Output = Result<SubscriptionHandle, ClientError>> + Send {
        let slot = self.dedup_slot(stream_name, consumer_name);
        self.open(stream_id, consumer_id, filter, slot)
    }

    /// A store that fails costs the dedup, not the subscription.
    fn dedup_slot(&self, stream: &str, consumer: &str) -> Option<Arc<dyn SlotRef>> {
        let store = self.inner.ack_store.as_ref()?;
        let slot = store.slot(stream, consumer);
        if let Err(e) = &slot {
            let errors = &self.inner.metrics.ackstore_errors;
            errors.fetch_add(1, Ordering::Relaxed);
            warn!(stream, consumer, error = %e, "ackstore: no slot, this subscription has no dedup");
        }
        slot.ok()
    }

    fn open(
        &self,
        stream_id: u32,
        consumer_id: u32,
        filter: &[u8],
        dedup: Option<Arc<dyn SlotRef>>,
    ) -> impl Future<Output = Result<SubscriptionHandle, ClientError>> + Send {
        let inner = Arc::clone(&self.inner);
        let (seq, sub_id) = (inner.seq_alloc.next(), inner.sub_id_alloc.next());
        let frame = body(consumer_id, sub_id, filter).encode(seq);
        let has_slot = dedup.is_some();
        let registration = Registration {
            consumer_id,
            stream_id,
            // Only the broker knows the consumer's mode, and the reply says
            // it. Until then: queue, so a message in that window reaches this
            // subscription and not its siblings.
            fanout: false,
            dedup,
            sub_id,
            filter,
            frame: frame.clone(),
            opened_by: seq,
        };
        let handle = SubscriptionHandle::open(&inner, registration);
        async move {
            let reply = inner.request(seq, frame).await?;
            // The consumer id in the low 32 bits, its mode in bit 63.
            if let Some(number) = reply.first_chunk().copied().map(u64::from_le_bytes) {
                inner.subscriptions.set_fanout(consumer_id, number >> 63 == 1);
            }
            // Not before: only now it is sure that the broker knows the consumer.
            if has_slot {
                inner.send_control(cursor_request(&inner, consumer_id))?;
            }
            Ok(handle)
        }
    }

    /// [`Client::subscribe`] for many filters in one round-trip, up to 1024.
    ///
    /// The broker may refuse some of them: those are in
    /// [`SubscribeBatchOutcome::rejected`], and the others are open.
    pub fn subscribe_batch(
        &self,
        stream_id: u32,
        consumer_id: u32,
        filters: Vec<Vec<u8>>,
    ) -> impl Future<Output = Result<SubscribeBatchOutcome, ClientError>> + Send {
        let inner = Arc::clone(&self.inner);
        let seq = inner.seq_alloc.next();
        let mut entries = Vec::with_capacity(filters.len());
        let mut handles = Vec::with_capacity(filters.len());
        for filter in &filters {
            let sub_id = inner.sub_id_alloc.next();
            let entry = body(consumer_id, sub_id, filter);
            let registration = Registration {
                consumer_id,
                stream_id,
                fanout: false,
                dedup: None,
                sub_id,
                filter,
                // For a reconnect. The batch would open again what was closed
                // since.
                frame: entry.encode(inner.seq_alloc.next()),
                opened_by: seq,
            };
            handles.push(SubscriptionHandle::open(&inner, registration));
            entries.push(entry);
        }
        let frame = SubscribeBatch { entries }.encode(seq);
        async move {
            let reply = inner.request(seq, frame).await?;
            let reply = RepSubscribeBatch::decode_body(&reply)
                .map_err(|_| ClientError::Proto(ProtoError::InvalidLength))?;
            let fanout = reply.fanout_consumers.contains(&consumer_id);
            inner.subscriptions.set_fanout(consumer_id, fanout);

            let mut outcome = SubscribeBatchOutcome {
                accepted: Vec::with_capacity(handles.len()),
                rejected: Vec::new(),
            };
            for (index, handle) in handles.into_iter().enumerate() {
                // The reply names only what was refused.
                match reply.errors.iter().find(|e| e.subscription_id == handle.sub_id) {
                    Some(e) => outcome.rejected.push(SubscribeReject { index, code: e.code }),
                    None => outcome.accepted.push(handle),
                }
            }
            Ok(outcome)
        }
    }
}
