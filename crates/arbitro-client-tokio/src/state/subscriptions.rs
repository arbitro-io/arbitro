//! Routing registry: `subscription_id → consumer`, and each consumer with the
//! subscriptions it has here.
//!
//! Deliveries are keyed by subscription because several filtered
//! subscriptions may share one consumer, and a consumer-keyed table can only
//! hold one of them.
//!
//! Removal cascades downward and is the registry's job, never the
//! caller's: dropping a consumer drops its subscriptions; dropping the last
//! subscription of a consumer drops the consumer. No caller ever has to
//! sequence a teardown.

use std::collections::HashMap;
use std::sync::{Arc, RwLock, RwLockReadGuard};

use arbitro_proto::v2::cold::{ColdBody, Subscribe, SubscribeBatch, MAX_SUBSCRIBE_BATCH};
use bytes::Bytes;

use crate::ackstore::SlotRef;
use crate::consume::message::Message;
use crate::state::backlog::{delivery_queue, Backlog, DeliveryRx, DeliveryTx, Mark, Sent};
use crate::state::matcher::Matcher;

type Map<K, V> = HashMap<K, V, foldhash::fast::FixedState>;

/// Half of what a batch may hold: with the longest filters, a full one would
/// not fit in a body.
const REPLAY_BATCH: usize = MAX_SUBSCRIBE_BATCH / 2;

/// One subscription. Lives inside its consumer's list and nowhere else.
pub(crate) struct Subscription {
    matcher: Matcher,
    /// What the broker is asked for, again after a reconnect.
    request: Subscribe,
    /// The last frame that asked for it.
    opened_by: u64,
    tx: DeliveryTx,
}

impl Subscription {
    #[inline]
    pub fn id(&self) -> u32 {
        self.request.subscription_id
    }

    #[inline]
    pub fn send(&self, msg: Message) -> Option<Sent> {
        self.tx.send(msg)
    }
}

/// One consumer and every subscription on it.
#[derive(Default)]
pub(crate) struct Consumer {
    pub stream_id: u32,
    /// Only the broker knows it, and the first reply says it. Until then:
    /// queue, so a message in that window reaches the one it was sent to.
    fanout: bool,
    /// Durable redelivery dedup, keyed `(stream, consumer)` by the store.
    /// Shared by every subscription here, and consulted ONCE per message —
    /// once per subscription would let the first one mark the seq and the
    /// rest discard it as a duplicate.
    pub dedup: Option<Arc<dyn SlotRef>>,
    subs: Vec<Subscription>,
}

/// What one wire entry resolves to: a consumer, and which one of its
/// subscriptions the broker named.
pub(crate) struct Route<'a> {
    pub consumer: &'a Consumer,
    picked: usize,
}

impl<'a> Route<'a> {
    /// Every subscription one entry goes to.
    ///
    /// Queue mode has exactly one: the broker already picked it, and it only
    /// picks ones whose filter matched, so re-checking here would redo the
    /// server's work. Fanout collapses to one copy per
    /// `(connection, consumer)`, so the filter decides here.
    #[inline]
    pub fn targets<'s>(&self, subject: &'s [u8]) -> impl Iterator<Item = &'a Subscription> + 's
    where
        'a: 's,
    {
        let Consumer { fanout, ref subs, .. } = *self.consumer;
        let range = if fanout { 0..subs.len() } else { self.picked..self.picked + 1 };
        subs[range]
            .iter()
            .filter(move |s| !fanout || s.matcher.accepts(subject))
    }
}

/// The routing table held still for one frame: one lock for all its entries.
pub(crate) struct Routes<'a>(RwLockReadGuard<'a, Index>);

impl Routes<'_> {
    /// `None` for an unknown subscription — a delivery that arrived after the
    /// handle was dropped, or before a reconnect replay confirmed it.
    #[inline]
    pub fn get(&self, sub_id: u32) -> Option<Route<'_>> {
        let place = self.0.by_sub.get(&sub_id)?;
        let consumer = self.0.by_consumer.get(&place.consumer_id)?;
        Some(Route { consumer, picked: place.at })
    }
}

/// What a caller supplies to open a subscription.
pub(crate) struct Registration {
    pub request: Subscribe,
    pub stream_id: u32,
    pub dedup: Option<Arc<dyn SlotRef>>,
    /// The frame that asks for it: until that is answered, the reply decides.
    pub opened_by: u64,
}

/// Where a subscription is: its consumer, and its index in the list there.
struct Place {
    consumer_id: u32,
    at: usize,
}

#[derive(Default)]
struct Index {
    by_sub: Map<u32, Place>,
    by_consumer: Map<u32, Consumer>,
}

impl Index {
    fn add(&mut self, stream_id: u32, dedup: Option<Arc<dyn SlotRef>>, sub: Subscription) {
        let consumer_id = sub.request.consumer_id;
        let consumer = self.by_consumer.entry(consumer_id).or_default();
        consumer.stream_id = stream_id;
        consumer.dedup = dedup;
        let at = consumer.subs.len();
        self.by_sub.insert(sub.id(), Place { consumer_id, at });
        consumer.subs.push(sub);
    }

    /// Returns the consumer it was of, which goes with its last one.
    fn remove(&mut self, sub_id: u32) -> Option<u32> {
        let Place { consumer_id, at } = self.by_sub.remove(&sub_id)?;
        let subs = &mut self.by_consumer.get_mut(&consumer_id)?.subs;
        subs.swap_remove(at);
        if let Some(moved) = subs.get(at) {
            self.by_sub.insert(moved.id(), Place { consumer_id, at });
        } else if subs.is_empty() {
            self.by_consumer.remove(&consumer_id);
        }
        Some(consumer_id)
    }
}

/// The client's routing table. Both maps live under one lock so they can
/// never disagree about which subscriptions a consumer has.
pub(crate) struct Subscriptions {
    inner: RwLock<Index>,
    backlog: Arc<Backlog>,
}

impl std::fmt::Debug for Subscriptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let g = self.inner.read().unwrap();
        f.debug_struct("Subscriptions")
            .field("subscriptions", &g.by_sub.len())
            .field("consumers", &g.by_consumer.len())
            .finish()
    }
}

impl Subscriptions {
    pub fn new(backlog: Arc<Backlog>) -> Self {
        Self {
            inner: RwLock::default(),
            backlog,
        }
    }

    // ── Delivery ────────────────────────────────────────────────────────

    #[inline]
    pub fn routes(&self) -> Routes<'_> {
        Routes(self.inner.read().unwrap())
    }

    /// Whether reading on would give some subscription work it lacks. With
    /// none open there is nothing to hold back for.
    pub fn any_hungry(&self, mark: Mark) -> bool {
        let g = self.inner.read().unwrap();
        g.by_consumer.is_empty()
            || g.by_consumer
                .values()
                .any(|c| c.subs.iter().any(|s| s.tx.is_hungry(mark)))
    }

    // ── Lifecycle ───────────────────────────────────────────────────────

    /// Open a subscription, returning its receiver.
    ///
    /// Re-registering an existing id replaces it: the old channel is dropped
    /// and its receiver sees the close. The stream and the dedup slot of the
    /// consumer come from the newest registration.
    pub fn register(&self, reg: Registration) -> DeliveryRx {
        let (tx, rx) = delivery_queue(Arc::clone(&self.backlog));
        let filter = reg.request.filters.first();
        let fresh = Subscription {
            matcher: Matcher::new(filter.map_or(&[], Vec::as_slice)),
            request: reg.request,
            opened_by: reg.opened_by,
            tx,
        };
        let mut g = self.inner.write().unwrap();
        g.remove(fresh.id());
        g.add(reg.stream_id, reg.dedup, fresh);
        rx
    }

    /// Set a consumer's delivery mode. The broker is the authority, and it
    /// only reports it in the subscribe reply — which lands after the
    /// subscription is already registered, so the flag arrives second.
    pub fn set_fanout(&self, consumer_id: u32, fanout: bool) {
        let mut g = self.inner.write().unwrap();
        if let Some(consumer) = g.by_consumer.get_mut(&consumer_id) {
            consumer.fanout = fanout;
        }
    }

    /// Retire one subscription. Siblings keep running; the consumer goes
    /// away only when its last subscription does. Returns that consumer, or
    /// `None` when the subscription was gone already.
    pub fn remove(&self, sub_id: u32) -> Option<u32> {
        self.inner.write().unwrap().remove(sub_id)
    }

    /// Retire a consumer and everything under it. Called when the broker has
    /// been told to delete the consumer, so the local routes cannot outlive
    /// it — a stale route would otherwise sit in the table until teardown and
    /// catch deliveries if the id were ever recycled.
    pub fn remove_consumer(&self, consumer_id: u32) {
        let mut g = self.inner.write().unwrap();
        let gone = g.by_consumer.remove(&consumer_id).unwrap_or_default();
        for sub in &gone.subs {
            g.by_sub.remove(&sub.id());
        }
        drop(g);
        // Without it, the ones left may be hungry again.
        self.backlog.nudge();
    }

    /// The connection is over for good. Every reader sees its stream end once
    /// it has taken what was already queued.
    pub fn close_all(&self) {
        *self.inner.write().unwrap() = Index::default();
        self.backlog.nudge();
    }

    // The stream-level counterpart is deliberately absent: `delete_stream`
    // takes a name and the client keeps no name → id map, so it cannot say
    // which consumers to retire. Deleting a stream therefore still strands
    // its routes until teardown — the same shape as the consumer leak above,
    // one level up, and not fixable without that map.

    // ── Reconnect ───────────────────────────────────────────────────────

    /// The frames that open every subscription again. One whose request is
    /// still `awaited` is not open yet: its own frame is on the way, and with a
    /// second one all that waits there would come twice.
    pub fn replay_frames(
        &self,
        next_seq: impl Fn() -> u64,
        awaited: impl Fn(u64) -> bool,
    ) -> Vec<Bytes> {
        let mut g = self.inner.write().unwrap();
        let mut open: Vec<_> = g
            .by_consumer
            .values_mut()
            .flat_map(|c| &mut c.subs)
            .filter(|s| !awaited(s.opened_by))
            .collect();
        let frame = |subs: &mut [&mut Subscription]| {
            let seq = next_seq();
            let again = |s: &mut &mut Subscription| {
                s.opened_by = seq;
                s.request.clone()
            };
            let entries = subs.iter_mut().map(again).collect();
            SubscribeBatch { entries }.encode(seq)
        };
        open.chunks_mut(REPLAY_BATCH).map(frame).collect()
    }

    /// The subscriptions that the frame `seq` was the last to ask for.
    pub fn opened_by(&self, seq: u64) -> Vec<u32> {
        let g = self.inner.read().unwrap();
        g.by_consumer
            .values()
            .flat_map(|c| &c.subs)
            .filter(|s| s.opened_by == seq)
            .map(Subscription::id)
            .collect()
    }

    // ── Queries ─────────────────────────────────────────────────────────

    /// Durable dedup slot of a consumer: `AckStateRep` speaks in consumers.
    pub fn dedup_of(&self, consumer_id: u32) -> Option<Arc<dyn SlotRef>> {
        self.inner
            .read()
            .unwrap()
            .by_consumer
            .get(&consumer_id)
            .and_then(|c| c.dedup.clone())
    }

    /// Consumers carrying a durable dedup slot: the ones to ask the broker for.
    pub fn dedup_consumers(&self) -> Vec<u32> {
        let g = self.inner.read().unwrap();
        g.by_consumer
            .iter()
            .filter(|(_, c)| c.dedup.is_some())
            .map(|(id, _)| *id)
            .collect()
    }
}

#[cfg(test)]
#[path = "subscriptions_tests.rs"]
mod tests;
