//! Subscriptions and their messages.
//!
//! * `subscribing` — the part of [`Client`](crate::Client) that opens them.
//! * [`demux`] — from the frames of the broker to the subscriptions.
//! * [`message`] — one delivery, and how it is acked.

use std::sync::atomic::Ordering;
use std::sync::Arc;

use arbitro_proto::v2::cold::{ColdBody, Unsubscribe};

use crate::consume::message::Message;
use crate::state::backlog::DeliveryRx;
use crate::state::subscriptions::Registration;
use crate::state::Held;

pub mod demux;
pub mod message;
mod subscribing;

pub use subscribing::{SubscribeBatchOutcome, SubscribeReject};

/// Handle to an active subscription.
///
/// Dropping the handle unregisters the subscription locally and tells the
/// broker to retire it, which requeues what was delivered and not acked by
/// then.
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
    /// Register the subscription here, before the broker knows about it.
    /// Dropping the handle undoes it, so a refused, timed-out or cancelled
    /// subscribe leaves nothing behind.
    fn open(inner: &Arc<Held>, reg: Registration) -> Self {
        inner
            .metrics
            .active_subscriptions
            .fetch_add(1, Ordering::Relaxed);
        let (sub_id, consumer_id) = (reg.request.subscription_id, reg.request.consumer_id);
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
        // Its siblings on the same consumer go on.
        self.inner.subscriptions.remove(self.sub_id);
        self.inner
            .metrics
            .active_subscriptions
            .fetch_sub(1, Ordering::Relaxed);
        let body = Unsubscribe {
            consumer_id: self.consumer_id,
            subscription_id: Some(self.sub_id),
        };
        // Only a closed client refuses it, and there the broker retires every
        // binding of the connection by itself.
        let frame = body.encode(self.inner.seq_alloc.next());
        let _ = self.inner.send_control(frame);
    }
}
