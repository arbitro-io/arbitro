//! Everything the command worker does because it is time. It sleeps until the
//! next of these is due: a shard with nothing scheduled does not wake up.

use std::time::{Duration, Instant};

use arbitro_common::Insert;
use arbitro_engine_v2::command::{AckEntry, Command};
use arbitro_engine_v2::types::BindingId;

use crate::shard::deliveries::After;
use crate::shard::drain_events::DrainEvent;
use crate::shard::place::PlaceId;
use crate::shard::retention::SWEEP_INTERVAL;
use crate::shard::worker::CommandWorker;

/// How late an ack deadline or a delayed nack may be. Never early.
pub(super) const WHEEL_TICK_MS: u64 = 100;
/// What a crash may make a consumer do twice, with the sweep that writes it
/// to disk.
const PROGRESS_INTERVAL_MS: u64 = 250;
/// Between two tries when the drain has no room for what it is told.
const RETRY: Duration = Duration::from_millis(1);

#[derive(Debug, Clone, Copy)]
pub(in crate::shard) enum Timer {
    /// The time to ack what the drain gave in `round` is over.
    AckWait {
        binding: BindingId,
        seq: u64,
        round: u32,
    },
    /// A nack asked for it to be given again only now.
    Owed { place: PlaceId, seq: u64 },
}

impl CommandWorker {
    #[inline]
    pub(super) fn now_ms(&self) -> u64 {
        self.epoch.elapsed().as_millis() as u64
    }

    pub(super) fn owe_at(&mut self, place: PlaceId, seq: u64, at_ms: u64) {
        if self.wheel.insert(Timer::Owed { place, seq }, at_ms) == Insert::Elapsed {
            self.outbox.push(DrainEvent::Owed { place, seq });
        }
    }

    pub(super) fn run_due(&mut self) {
        let now = Instant::now();
        if now >= self.next_sweep {
            let pause = self.sweep_retention();
            if pause == SWEEP_INTERVAL {
                self.sweep_memory();
            }
            // From the end of the round: acks were waiting for it.
            self.next_sweep = Instant::now() + pause;
        }
        let now_ms = now.duration_since(self.epoch).as_millis() as u64;
        if self.wheel.next_expiry_ms().is_some_and(|due| due <= now_ms) {
            self.expire(now_ms);
        }
        if self.progress_due().is_some_and(|due| due <= now_ms) {
            self.save_progress();
            self.last_progress_ms = now_ms;
        }
    }

    /// What nobody will ask for again: places without readers that say nothing
    /// new, and the message ids of streams that are not written to.
    pub(super) fn sweep_memory(&mut self) {
        let oldest = self.store.lock().info().first_seq;
        if self.ledger.sweep(oldest) {
            self.outbox.snapshot_due();
        }
        let now_ms = self.clock.now_ms();
        for tracker in self.idempotency.read().values() {
            tracker.lock().advance_to(now_ms);
        }
    }

    pub(super) fn until_next_due(&self) -> Duration {
        let now = Instant::now();
        let mut pause = self.next_sweep.saturating_duration_since(now);
        if self.outbox.is_waiting() {
            pause = pause.min(RETRY);
        }
        let due = [self.wheel.next_expiry_ms(), self.progress_due()];
        for at_ms in due.into_iter().flatten() {
            let at = self.epoch + Duration::from_millis(at_ms);
            pause = pause.min(at.saturating_duration_since(now));
        }
        pause
    }

    fn progress_due(&self) -> Option<u64> {
        let moved = self.ledger.has_moved();
        moved.then(|| self.last_progress_ms + PROGRESS_INTERVAL_MS)
    }

    fn expire(&mut self, now_ms: u64) {
        let mut expired = std::mem::take(&mut self.expired);
        self.wheel.advance_to(now_ms, &mut expired);
        for timer in expired.drain(..) {
            match timer {
                Timer::Owed { place, seq } => self.outbox.push(DrainEvent::Owed { place, seq }),
                Timer::AckWait { binding, seq, round } => self.ack_wait_over(binding, seq, round),
            }
        }
        self.expired = expired;
    }

    pub(super) fn ack_wait_over(&mut self, binding: BindingId, seq: u64, round: u32) {
        let held = self.engine.ctx().catalog.binding(binding);
        // Acked since, or given anew with a deadline of its own.
        let Some(b) = held.filter(|b| b.is_pending_since(seq, round)) else {
            return;
        };
        let entry = AckEntry {
            stream_id: b.stream_id,
            seq,
            sub_id: b.external_sub_id,
        };
        let (conn_id, consumer_id) = (b.connection_id, b.consumer_id);
        let released = self.engine.execute(&Command::Nack {
            conn_id,
            consumer_id,
            entries: &[entry],
        });
        self.apply(&released, After::GiveAgain);
    }
}
