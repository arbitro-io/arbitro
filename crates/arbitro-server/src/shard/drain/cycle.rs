//! One drain cycle: what is owed first, then the places that are behind, then
//! the ones in step. Each part has a budget, so none keeps the others waiting.

use arbitro_store::Store;

use super::dispatch::{Dispatch, Fate};
use super::owed::Wait;
use super::position::Walk;
use super::scene::Scene;
use super::writers::Writers;
use crate::shard::accumulator::Accumulator;
use crate::shard::drain_events::{DrainEvent, DrainEventConsumer};
use crate::shard::place::Addressee;
use crate::shard::router::SharedStore;
use crate::shard::shared::DrainSnapshot;
use crate::shard::worker::ActiveBinding;

/// Entries per store walk call.
const WALK_CHUNK: u64 = 32;

/// A cycle that gathered this much sends it before it reads on.
const CYCLE_FULL_BYTES: usize = 8 << 20;

/// When the drain has to look again.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::shard) enum Next {
    /// The budget ran out before the work did.
    Again,
    /// In a moment: a full writer announces nothing when it has room again.
    Soon,
    /// When the gate opens.
    Parked,
}

pub(in crate::shard) struct Cycle {
    pub dispatch: Dispatch,
    owing: Vec<u32>,
    walking: Vec<(u64, u32)>,
    /// Bindings with room for what the place at hand is owed.
    takers: Vec<u32>,
    /// Whose any place may use `takers`. `None`: only the one they are of.
    takers_of: Option<Addressee>,
    seqs: Vec<u64>,
    /// Which of several places goes first: another one every cycle.
    turn: usize,
    cut_short: bool,
    failed: bool,
}

impl Cycle {
    pub(super) fn new(stall_evict_ms: u64) -> Self {
        Self {
            dispatch: Dispatch::new(stall_evict_ms),
            owing: Vec::new(),
            walking: Vec::new(),
            takers: Vec::new(),
            takers_of: None,
            seqs: Vec::new(),
            turn: 0,
            cut_short: false,
            failed: false,
        }
    }

    // ── What is new ─────────────────────────────────────────────────────

    pub(super) fn sync(&mut self, snap: &DrainSnapshot) {
        let readers = snap.bindings.iter();
        let line = |b: &ActiveBinding| (b.connection_id, b.consumer_id);
        let readers: Vec<_> = readers.map(|b| (b.place.slot, line(b))).collect();
        self.dispatch.positions.sync(&snap.places, &readers);
        self.dispatch.writers.sync(&snap.bindings);
        self.dispatch.caches.clear();
    }

    pub(super) fn hear(&mut self, events: &mut DrainEventConsumer) {
        let mut credit = false;
        while let Ok(event) = events.try_recv() {
            match event {
                DrainEvent::Credit {
                    consumer_id,
                    subject_hash,
                } => {
                    self.dispatch.counts.dec(consumer_id, subject_hash);
                    credit = true;
                }
                DrainEvent::Owed { place, seq } => self.dispatch.positions.owe(place, seq),
                DrainEvent::ConsumerRemoved { consumer_id } => {
                    self.dispatch.counts.forget(consumer_id);
                }
            }
        }
        if credit {
            self.dispatch.positions.ask_again();
        }
    }

    // ── The cycle ───────────────────────────────────────────────────────

    /// Holds the store lock while it reads, and does not take it for nothing:
    /// every publish wakes the drain and wants that lock for the next one.
    pub(super) fn run(&mut self, scene: Scene<'_>, store: &SharedStore, max_feed: usize) -> Next {
        self.turn = self.turn.wrapping_add(1);
        self.cut_short = false;
        self.failed = false;
        let window = |b| scene.binding(b).is_some_and(|b| scene.has_window(b));
        if !self.dispatch.positions.can_move(window) {
            return Next::Parked;
        }
        {
            let store = store.lock();
            let end = store.info().last_seq + 1;
            let Dispatch {
                positions, writers, frames, ..
            } = &mut self.dispatch;
            self.owing.clear();
            self.walking.clear();
            let has_room = |b| can_take(scene, writers, frames, b);
            positions.plan(end, has_room, &mut self.owing, &mut self.walking);
            self.give_owed(scene, &**store, max_feed);
            self.catch_up(scene, &**store, end, max_feed);
            self.follow(scene, &**store, end, max_feed);
        }
        self.cut_short |= self.dispatch.positions.take_reached_owed();
        let full = self.dispatch.writers.settle();
        if self.cut_short {
            Next::Again
        } else if full || self.failed {
            Next::Soon
        } else {
            Next::Parked
        }
    }

    fn is_full(&self) -> bool {
        self.dispatch.frames.gathered() >= CYCLE_FULL_BYTES
    }

    // ── What is owed ────────────────────────────────────────────────────

    fn give_owed(&mut self, scene: Scene<'_>, store: &dyn Store, mut budget: usize) {
        self.takers_of = None;
        for i in 0..self.owing.len() {
            if budget == 0 || self.is_full() {
                self.cut_short = true;
                return;
            }
            let slot = self.owing[(self.turn % self.owing.len() + i) % self.owing.len()];
            budget -= self.give_owed_at(scene, store, slot, budget);
        }
    }

    /// Returns how many it offered.
    fn give_owed_at(
        &mut self,
        scene: Scene<'_>,
        store: &dyn Store,
        slot: u32,
        budget: usize,
    ) -> usize {
        let who = self.dispatch.positions.shares_owed(slot);
        if who.is_none() || who != self.takers_of {
            self.find_takers(scene, slot);
            self.takers_of = who;
        }
        if self.takers.is_empty() {
            return 0;
        }
        let Dispatch {
            positions, counts, ..
        } = &mut self.dispatch;
        let takers = &self.takers;
        let below = |b: u32, hash| {
            let binding = scene.binding(b);
            binding.is_some_and(|b| !counts.is_full(b.consumer_id, hash))
        };
        let may_go = |wait| match wait {
            Wait::Fresh => true,
            Wait::Limited { hash } => takers.iter().any(|&b| below(b, hash)),
            Wait::Nobody => false,
        };
        let owed = &mut positions.at_mut(slot).owed;
        self.cut_short |= owed.ask(budget, may_go, &mut self.seqs);
        for i in 0..self.seqs.len() {
            let seq = self.seqs[i];
            if self.is_full() || self.failed || !self.offer(scene, store, slot, seq) {
                self.dispatch.positions.at_mut(slot).owed.pause_at(seq);
                self.cut_short |= self.is_full();
                break;
            }
        }
        self.seqs.len()
    }

    fn find_takers(&mut self, scene: Scene<'_>, slot: u32) {
        let Dispatch {
            positions, writers, frames, ..
        } = &mut self.dispatch;
        self.takers.clear();
        let takers = positions.takers(slot).iter().copied();
        self.takers.extend(takers.filter(|&b| can_take(scene, writers, frames, b)));
    }

    /// `false`: there is no room left for any of them.
    fn offer(&mut self, scene: Scene<'_>, store: &dyn Store, slot: u32, seq: u64) -> bool {
        let dispatch = &mut self.dispatch;
        // Not in the store any more: nothing calls back.
        let mut fate = Fate::Done;
        let read = store.get(seq, &mut |entry| fate = dispatch.pass_owed(scene, entry, slot));
        if let Err(e) = read {
            tracing::warn!(error = ?e, seq, "drain: store read failed");
            self.failed = true;
            return false;
        }
        let position = dispatch.positions.at_mut(slot);
        match fate {
            Fate::Given => position.owed.settle(seq),
            Fate::Done => {
                position.owed.settle(seq);
                position.def.let_go(seq);
                dispatch.notices.done(position.def.id, seq);
            }
            Fate::Waits { wait, turned_away } => {
                position.owed.keep(seq, wait, turned_away);
                if turned_away {
                    self.find_takers(scene, slot);
                    return !self.takers.is_empty();
                }
            }
        }
        true
    }

    // ── Walks ───────────────────────────────────────────────────────────

    /// Move the places that are behind, up to the tail or the end.
    fn catch_up(&mut self, scene: Scene<'_>, store: &dyn Store, end: u64, max_feed: usize) {
        let mut budget = max_feed as u64;
        let n = self.walking.len();
        for i in 0..n {
            let slot = self.walking[(self.turn % n + i) % n].1;
            if !self.has_room(scene, slot) {
                continue;
            }
            while let Some(at) = self.dispatch.positions.moving(slot).filter(|&at| at < end) {
                if budget == 0 || self.failed || self.is_full() {
                    self.cut_short |= !self.failed;
                    return;
                }
                let tail = self.dispatch.positions.tail();
                let limit = if at < tail { tail } else { end };
                let to = self.walk(scene, store, Walk::From(at), at, limit, &mut budget);
                let positions = &mut self.dispatch.positions;
                positions.advance(Walk::From(at), to, &self.walking);
            }
        }
    }

    /// Those that walked before this one may have used it up. It could still
    /// walk past what is not for it, but stops at the first that is, and reads
    /// that again: not worth it with many places and a small window.
    fn has_room(&mut self, scene: Scene<'_>, slot: u32) -> bool {
        let Dispatch {
            positions, writers, frames, ..
        } = &mut self.dispatch;
        let mut readers = positions.readers(slot).iter();
        readers.any(|&b| can_take(scene, writers, frames, b))
    }

    /// Move the places in step, as long as there are any.
    fn follow(&mut self, scene: Scene<'_>, store: &dyn Store, end: u64, max_feed: usize) {
        let mut budget = max_feed as u64;
        while self.dispatch.positions.in_step() > 0 {
            let at = self.dispatch.positions.tail();
            if at >= end {
                return;
            }
            if budget == 0 || self.failed || self.is_full() {
                self.cut_short |= !self.failed;
                return;
            }
            let to = self.walk(scene, store, Walk::Tail, at, end, &mut budget);
            self.dispatch.positions.advance(Walk::Tail, to, &[]);
        }
    }

    /// Read a chunk from `at`, not past `limit`. Returns how far it got: a seq
    /// that was not read stays ahead.
    fn walk(
        &mut self,
        scene: Scene<'_>,
        store: &dyn Store,
        walk: Walk,
        at: u64,
        limit: u64,
        budget: &mut u64,
    ) -> u64 {
        // Past what the store forgot: that range has nothing to read.
        let from = store.seek(at).unwrap_or(limit);
        if from >= limit {
            return limit;
        }
        let to = limit.min(from + WALK_CHUNK.min(*budget));
        *budget -= to - from;
        let dispatch = &mut self.dispatch;
        let mut stopped = None;
        let mut read_to = from;
        let outcome = store.for_each(from, to, &mut |entry| {
            let deserted = walk == Walk::Tail && dispatch.positions.in_step() == 0;
            if deserted || dispatch.frames.gathered() >= CYCLE_FULL_BYTES {
                stopped.get_or_insert(entry.seq);
            }
            if stopped.is_none() {
                dispatch.pass(scene, entry, walk);
                read_to = entry.seq + 1;
            }
        });
        if let Err(e) = outcome {
            tracing::warn!(error = ?e, from, to, read_to, "drain: store read failed");
            self.failed = true;
            return stopped.unwrap_or(read_to);
        }
        stopped.unwrap_or(to)
    }
}

/// Could binding `b` be given anything now? A frame that is open for its socket
/// has room also when the writer has none for another.
fn can_take(scene: Scene<'_>, writers: &mut Writers, frames: &Accumulator, b: u32) -> bool {
    let Some(b) = scene.binding(b).filter(|b| scene.has_window(b)) else {
        return false;
    };
    frames.find(b.connection_id, b.stream_id).is_some() || writers.has_room(b)
}
