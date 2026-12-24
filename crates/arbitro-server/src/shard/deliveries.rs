//! News from the drain, and what a change in the engine means to the drain.

use std::collections::{HashMap, HashSet};

use arbitro_common::Insert;
use arbitro_engine_v2::command::{Command, DeliveredEntry};
use arbitro_engine_v2::types::{BindingId, ConsumerId, QueueId};
use arbitro_engine_v2::{DeltaEvents, Released};

use crate::shard::drain_events::DrainEvent;
use crate::shard::place::{Addressee, PlaceId};
use crate::shard::shared::DrainNotification;
use crate::shard::timers::Timer;
use crate::shard::worker::CommandWorker;

/// What happens to the messages an engine change took out of flight.
#[derive(Debug, Clone, Copy)]
pub(super) enum After {
    Acked,
    GiveAgain,
    GiveLater { at_ms: u64 },
    /// Another copy of it still is: a subscription that takes over from two
    /// that are gone may be given the one of each.
    StillInFlight,
}

impl CommandWorker {
    // ── From the drain ──────────────────────────────────────────────────

    pub(super) fn handle_notification(&mut self, notice: DrainNotification) {
        match notice {
            DrainNotification::Delivered {
                binding_id,
                consumer_id,
                queue_id,
                place,
                entries,
            } => {
                let known = self.ledger.given(place, entries.iter().map(|e| e.seq));
                if self.engine.ctx().catalog.binding(binding_id).is_some() {
                    self.in_flight(binding_id, &entries);
                } else {
                    let place = known.then_some(place);
                    self.given_to_nobody(consumer_id, queue_id, place, &entries);
                }
            }
            DrainNotification::Held { place, seq } => {
                self.ledger.given(place, std::iter::once(seq));
            }
            DrainNotification::Done { place, seq } => self.ledger.let_go(place, seq),
            DrainNotification::ConnectionDead(conn) => {
                let events = self.engine.mark_connection_dead(conn);
                self.apply(&events, After::GiveAgain);
                // Still there but slow, it would wait for messages for ever.
                self.registry.close(conn.0);
            }
        }
    }

    fn in_flight(&mut self, binding: BindingId, entries: &[DeliveredEntry]) {
        let Some(b) = self.engine.ctx().catalog.binding(binding) else {
            return;
        };
        let stream_id = b.stream_id;
        let ack_wait_ms = self.engine.consumer(b.consumer_id).map_or(0, |c| c.ack_wait_ms);
        let events = self.engine.execute(&Command::Delivered {
            stream_id,
            binding_id: binding,
            entries,
        });
        self.apply(&events, After::StillInFlight);
        if ack_wait_ms == 0 {
            return;
        }
        let at_ms = self.now_ms() + u64::from(ack_wait_ms);
        for e in entries {
            let timer = Timer::AckWait {
                binding,
                seq: e.seq,
                round: e.round,
            };
            let outcome = self.wheel.insert(timer, at_ms);
            debug_assert_eq!(outcome, Insert::Scheduled, "it is in the future");
        }
    }

    /// The subscription was gone by the time the news of it arrived: nobody
    /// will ack these. `place`: where they have to be given again.
    fn given_to_nobody(
        &mut self,
        consumer_id: ConsumerId,
        queue_id: QueueId,
        place: Option<PlaceId>,
        entries: &[DeliveredEntry],
    ) {
        let count = entries.len() as u32;
        self.counters.dec_inflight_bulk(consumer_id.0, queue_id.0, count);
        for e in entries {
            self.outbox.push(DrainEvent::Credit {
                consumer_id,
                subject_hash: e.subject_hash,
            });
            if let Some(place) = place {
                self.outbox.push(DrainEvent::Owed { place, seq: e.seq });
            }
        }
    }

    // ── To the drain ────────────────────────────────────────────────────

    /// Follow up a change in the engine: credit, places, bindings.
    pub(super) fn apply(&mut self, events: &DeltaEvents, after: After) {
        let one_holder = |a: &Released, b: &Released| a.binding_id == b.binding_id;
        for released in events.released.chunk_by(one_holder) {
            self.release(released, after);
        }
        for &binding in &events.bindings_retired {
            self.ledger.leave(binding);
        }
        if !events.bindings_retired.is_empty() {
            self.bindings.retain(|b| self.ledger.place_of(b.binding_id).is_some());
            self.outbox.snapshot_due();
        }
        if !events.consumers_removed.is_empty() {
            self.forget_consumers(&events.consumers_removed);
        }
    }

    /// `released`: what one binding had in flight and has no more.
    fn release(&mut self, released: &[Released], after: After) {
        let Released { binding_id, consumer_id, queue_id, .. } = released[0];
        let count = released.len() as u32;
        self.counters.dec_inflight_bulk(consumer_id.0, queue_id.0, count);
        let place = self.ledger.place_of(binding_id);
        for &Released { subject_hash, seq, .. } in released {
            self.outbox.push(DrainEvent::Credit { consumer_id, subject_hash });
            let Some(place) = place else {
                continue;
            };
            match after {
                After::Acked => self.ledger.finish(place, seq),
                After::GiveAgain => self.outbox.push(DrainEvent::Owed { place, seq }),
                After::GiveLater { at_ms } => self.owe_at(place, seq, at_ms),
                After::StillInFlight => {}
            }
        }
    }

    /// Ids are recycled: nothing kept under one of these may stay.
    fn forget_consumers(&mut self, removed: &[ConsumerId]) {
        for &consumer_id in removed {
            self.ledger.forget_consumer(consumer_id);
            self.counters.set_paused(consumer_id.0, false);
            self.nack_counts.retain(|(id, _), _| *id != consumer_id);
            self.outbox.push(DrainEvent::ConsumerRemoved { consumer_id });
        }
        let consumers = self.engine.list_consumers();
        let alive: HashSet<QueueId> = consumers.iter().map(|&(_, _, queue, _)| queue).collect();
        self.ledger.keep_queues(|queue| alive.contains(&queue));
        for queue in alive {
            // Whoever kept the progress of the group may be among them.
            self.ledger.touch(Addressee::Queue(queue));
        }
        self.outbox.snapshot_due();
    }

    // ── Progress ────────────────────────────────────────────────────────

    /// Put down how far everybody got, for after a restart.
    pub(super) fn save_progress(&mut self) {
        if !self.ledger.has_moved() {
            return;
        }
        // A queue id does not outlive the broker: the group's progress is with
        // the first of its consumers.
        let mut keepers: HashMap<QueueId, ConsumerId> = HashMap::new();
        for (consumer, _, queue, _) in self.engine.list_consumers() {
            let keeper = keepers.entry(queue).or_insert(consumer);
            *keeper = consumer.min(*keeper);
        }
        for addressee in self.ledger.take_moved() {
            let keeper = match addressee {
                Addressee::Consumer(consumer) => Some(consumer),
                Addressee::Queue(queue) => keepers.get(&queue).copied(),
            };
            if let Some(keeper) = keeper {
                self.names.set_consumer_progress(keeper, self.ledger.progress(addressee));
            }
        }
    }
}
