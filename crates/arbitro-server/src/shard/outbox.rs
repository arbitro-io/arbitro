//! What the command worker says to the drain, in the order it says it.
//!
//! Events go through the ring. What does not fit waits here, and everything
//! after it too. A snapshot waits as well: the drain takes one as proof that
//! the events ahead of it are in the ring.

use std::collections::VecDeque;

use crate::shard::drain_events::{DrainEvent, DrainEventProducer};

pub(in crate::shard) struct Outbox {
    ring: DrainEventProducer,
    waiting: VecDeque<DrainEvent>,
    snapshot_due: bool,
    /// Something was said that the drain was not woken for.
    news: bool,
}

impl Outbox {
    pub(in crate::shard) fn new(ring: DrainEventProducer) -> Self {
        Self {
            ring,
            waiting: VecDeque::new(),
            snapshot_due: false,
            news: false,
        }
    }

    #[inline]
    pub(in crate::shard) fn push(&mut self, event: DrainEvent) {
        self.news = true;
        if !self.waiting.is_empty() || self.ring.try_send(event).is_err() {
            self.waiting.push_back(event);
        }
    }

    /// Is there something new to wake the drain for? `true` once.
    #[inline]
    pub(in crate::shard) fn take_news(&mut self) -> bool {
        std::mem::take(&mut self.news)
    }

    /// There has to be a new snapshot, once everything before it was said.
    pub(in crate::shard) fn snapshot_due(&mut self) {
        self.snapshot_due = true;
    }

    /// May it be published now? `true` once for each time it was due.
    pub(in crate::shard) fn take_snapshot(&mut self) -> bool {
        let now = self.waiting.is_empty() && std::mem::take(&mut self.snapshot_due);
        self.news |= now;
        now
    }

    /// Does something wait for the drain to make room?
    #[inline]
    pub(in crate::shard) fn is_waiting(&self) -> bool {
        !self.waiting.is_empty()
    }

    /// Put into the ring what fits.
    pub(in crate::shard) fn retry(&mut self) {
        while let Some(&event) = self.waiting.front() {
            if self.ring.try_send(event).is_err() {
                return;
            }
            self.news = true;
            self.waiting.pop_front();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::shard::drain_events::{DrainEventRing, DRAIN_EVENT_CAP};
    use arbitro_engine_v2::types::ConsumerId;

    fn event(n: usize) -> DrainEvent {
        DrainEvent::Credit {
            consumer_id: ConsumerId(1),
            subject_hash: n as u32,
        }
    }

    #[test]
    fn what_does_not_fit_keeps_its_turn_and_holds_the_snapshot() {
        let (tx, mut rx) = DrainEventRing::new();
        let mut outbox = Outbox::new(tx);
        let count = DRAIN_EVENT_CAP + 10;
        (0..count).for_each(|n| outbox.push(event(n)));
        outbox.snapshot_due();
        assert!(outbox.is_waiting() && !outbox.take_snapshot());

        let mut seen = vec![rx.try_recv().unwrap()];
        outbox.push(event(count));
        outbox.retry();
        assert!(!outbox.take_snapshot(), "there was room for one");
        while let Ok(event) = rx.try_recv() {
            seen.push(event);
        }
        outbox.retry();
        assert!(outbox.take_snapshot() && !outbox.take_snapshot());
        seen.extend(std::iter::from_fn(|| rx.try_recv().ok()));
        assert_eq!(seen, (0..=count).map(event).collect::<Vec<_>>());
    }
}
