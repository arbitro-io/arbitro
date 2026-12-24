//! The drain: gives a shard's messages to whoever is subscribed to them.
//!
//! It reads the store and moves the places (`place.rs`) of the shard. It owns
//! where each one stands; the command worker owns the engine and remembers
//! what was given (`ledger.rs`). They share atomics and a snapshot, and talk
//! over two rings, one each way.
//!
//! * `position` — where every place stands, and which can move.
//! * `position/kin` — what the places of one addressee do for each other.
//! * `families` — the places of one addressee, seen as one.
//! * `owed` — what a place passed and still has to give.
//! * `cycle` — one pass: what is owed, who is behind, who is in step.
//! * `dispatch` — one message: who gets it, who waits for it.
//! * `turns` — which member of a group is asked first.
//! * `writers` — room at the connections, and which ones are lost.
//! * `subjects`, `payload`, `scene`, `notices` — what those work with.
//!
//! A cycle never waits for a connection: one without room is a place that
//! stays where it is, and the others go on.

mod cycle;
mod dispatch;
mod families;
#[cfg(test)]
mod harness;
#[cfg(test)]
mod kin_tests;
mod notices;
mod owed;
mod payload;
mod position;
mod scene;
mod subjects;
mod turns;
mod writers;

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use arbitro_common::SharedClock;

use self::cycle::{Cycle, Next};
use self::notices::tell;
use self::scene::Scene;
use crate::common::{Gate, NameRegistry};
use crate::shard::drain_events::DrainEventConsumer;
use crate::shard::router::SharedStore;
use crate::shard::shared::{
    DrainNotification, DrainSnapshot, NotifyProducer, SharedCounters, SnapshotSwap,
};

/// Between two looks at a writer that was full: it does not say when it has
/// room again.
const RETRY: Duration = Duration::from_millis(1);

pub(in crate::shard) struct DrainConfig {
    /// Messages one part of a cycle reads before it sends what it has.
    pub max_feed: usize,
    /// ROB-23: retire a connection whose writer took nothing for this many
    /// milliseconds. 0 = never. See `Config::drain_stall_evict_ms`.
    pub stall_evict_ms: u64,
}

/// What the drain of a shard is made of.
pub(in crate::shard) struct DrainParts {
    pub shard_id: u32,
    pub counters: Arc<SharedCounters>,
    pub snapshot: Arc<SnapshotSwap<DrainSnapshot>>,
    pub store: SharedStore,
    pub gate: Arc<Gate>,
    pub names: Arc<NameRegistry>,
    pub config: DrainConfig,
    pub running: Arc<AtomicBool>,
    /// To the command worker.
    pub notices: NotifyProducer,
    /// From the command worker.
    pub events: DrainEventConsumer,
    /// The clock that stamps messages on publish.
    pub clock: SharedClock,
}

pub(in crate::shard) struct DrainWorker {
    parts: DrainParts,
    cycle: Cycle,
    /// Held, so that its address cannot be the next one's.
    seen: Option<Arc<DrainSnapshot>>,
    round: u32,
}

impl DrainWorker {
    pub(in crate::shard) fn new(parts: DrainParts) -> Self {
        Self {
            cycle: Cycle::new(parts.config.stall_evict_ms),
            parts,
            seen: None,
            round: 0,
        }
    }

    pub(in crate::shard) async fn run(mut self) {
        let mut next = Next::Parked;
        loop {
            match next {
                Next::Again => tokio::task::coop::consume_budget().await,
                Next::Soon => {
                    // Either the gate or the time: both mean look again.
                    let _ = tokio::time::timeout(RETRY, self.parts.gate.acquire()).await;
                }
                Next::Parked => {
                    crate::lifecycle_trace!("19_1_gate_waiting", self.parts.shard_id as u64, 0, "shard");
                    self.parts.gate.acquire().await;
                    crate::lifecycle_trace!("19_2_gate_acquired", self.parts.shard_id as u64, 0, "shard");
                }
            }
            // INVARIANT: the gate is closed before anything is read, `running`
            // too: whoever opens it later wrote first.
            self.parts.gate.lock();
            if !self.parts.running.load(Ordering::Relaxed) {
                return;
            }
            next = self.turn().await;
        }
    }

    async fn turn(&mut self) -> Next {
        let p = &mut self.parts;
        // INVARIANT: before the events. A snapshot that is visible has
        // everything that was said ahead of it in the ring.
        let snap = p.snapshot.load();
        if self.seen.as_ref().is_none_or(|seen| !Arc::ptr_eq(seen, &snap)) {
            self.cycle.sync(&snap);
            self.seen = Some(Arc::clone(&snap));
        }
        self.cycle.hear(&mut p.events);

        self.round = self.round.wrapping_add(1);
        let scene = Scene {
            snap: &snap,
            counters: &p.counters,
            now_ms: p.clock.now_ms(),
            round: self.round,
        };
        let next = self.cycle.run(scene, &p.store, p.config.max_feed);

        let dispatch = &mut self.cycle.dispatch;
        tracing::trace!(
            shard = p.shard_id,
            tail = dispatch.positions.tail(),
            in_step = dispatch.positions.in_step(),
            behind = dispatch.positions.listed(),
            bytes = dispatch.frames.gathered(),
            ?next,
            "drain cycle"
        );
        dispatch.notices.send(&snap, &mut p.notices).await;
        dispatch.frames.flush(&p.names);
        for conn in dispatch.writers.news() {
            tell(&mut p.notices, DrainNotification::ConnectionDead(conn)).await;
        }
        next
    }
}

#[cfg(test)]
#[path = "drain_tests.rs"]
mod tests;
