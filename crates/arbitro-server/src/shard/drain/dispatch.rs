//! Who gets a message: from the store entry to the frames and the notices.

use arbitro_engine_v2::catalog::match_table::MatchEntry;
use arbitro_engine_v2::command::DeliveredEntry;
use arbitro_engine_v2::common::wire_hash_32;
use arbitro_engine_v2::types::{ConsumerId, QueueId, StreamId};
use arbitro_store::Entry;

use super::notices::Notices;
use super::owed::Wait;
use super::payload;
use super::position::{Positions, Walk};
use super::scene::Scene;
use super::subjects::{limit_of, StreamCaches, Subject};
use super::turns::Turns;
use super::writers::Writers;
use crate::shard::accumulator::{Accumulator, DeliveryEntry};
use crate::shard::consumer_subjects::SubjectCounts;
use crate::shard::place::PlaceId;
use crate::shard::worker::ActiveBinding;

/// Why a message is not on its way.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Refusal {
    /// Too many of its subject in flight already. What it waits for.
    Limited(Wait),
    /// Paused, full window, full or dead writer.
    NoRoom,
}

/// What became of a message that was owed.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Fate {
    /// Its place has nothing more to do with it: expired, deleted, given at
    /// another place, or to a binding that never acks.
    Done,
    /// The place has it in flight again.
    Given,
    /// `turned_away`: somebody would take it and has no room.
    Waits { wait: Wait, turned_away: bool },
}

struct Message<'a> {
    seq: u64,
    stream: StreamId,
    subject: &'a [u8],
    hash: u32,
    reply_to: &'a [u8],
    payload: &'a [u8],
}

/// A member of a group that would not take the message.
#[derive(Clone, Copy)]
struct Turned {
    queue: QueueId,
    slot: u32,
    why: Refusal,
}

pub(in crate::shard) struct Dispatch {
    pub positions: Positions,
    pub writers: Writers,
    pub frames: Accumulator,
    /// Messages in flight per consumer and subject.
    pub counts: SubjectCounts,
    pub caches: StreamCaches,
    pub notices: Notices,
    turns: Turns,
    matches: Vec<MatchEntry>,
    /// Who has a limit for the subject of the message at hand, in order.
    limits: Vec<(ConsumerId, u32)>,
    served: Vec<QueueId>,
    turned: Vec<Turned>,
    /// `copied[group_idx] == entry_no`: that `(connection, consumer)` has its
    /// copy of the entry at hand.
    copied: Vec<u64>,
    entry_no: u64,
}

impl Dispatch {
    pub(super) fn new(stall_evict_ms: u64) -> Self {
        Self {
            positions: Positions::default(),
            writers: Writers::new(stall_evict_ms),
            frames: Accumulator::default(),
            counts: SubjectCounts::default(),
            caches: StreamCaches::default(),
            notices: Notices::default(),
            turns: Turns::default(),
            matches: Vec::with_capacity(16),
            limits: Vec::new(),
            served: Vec::with_capacity(8),
            turned: Vec::with_capacity(8),
            copied: Vec::new(),
            entry_no: 0,
        }
    }

    /// Fill `matches` with the subscriptions it is for. `None`: nobody's.
    fn resolve<'e>(&mut self, scene: Scene<'_>, entry: &Entry<'e>) -> Option<Message<'e>> {
        let stream = entry.stream_id as usize;
        self.matches.clear();
        self.limits.clear();
        if !scene.snap.streams_read.get(stream).copied().unwrap_or(false) {
            return None;
        }
        let mt = scene.snap.match_tables.get(stream)?.as_ref()?;
        let subject = Subject {
            stream: entry.stream_id,
            birth_seq: scene.birth_of(stream),
            hash: wire_hash_32(entry.subject),
            bytes: entry.subject,
        };
        let literal = mt.lookup(subject.bytes);
        self.matches.extend_from_slice(literal.exact);
        self.matches.extend_from_slice(literal.catch_all);
        if mt.has_patterns() || mt.has_subject_limits() {
            let resolved = self.caches.resolve(subject, mt);
            self.limits.extend_from_slice(&resolved.limits);
            let literals = self.matches.len();
            for e in &resolved.patterns {
                // One subscription can match by a literal and by a pattern.
                if !self.matches[..literals].contains(e) {
                    self.matches.push(*e);
                }
            }
        }
        if self.matches.is_empty() {
            return None;
        }
        let (reply_to, payload) = payload::split(entry);
        Some(Message {
            seq: entry.seq,
            stream: StreamId(entry.stream_id),
            subject: entry.subject,
            hash: subject.hash,
            reply_to,
            payload,
        })
    }

    fn next_entry(&mut self, scene: Scene<'_>) {
        self.turns.order(&mut self.matches);
        self.entry_no += 1;
        self.served.clear();
        self.turned.clear();
        if self.copied.len() < scene.snap.bindings.len() {
            self.copied.resize(scene.snap.bindings.len(), 0);
        }
    }

    // ── On a walk ───────────────────────────────────────────────────────

    /// Give `entry` to whom it is for, among the places this walk moves.
    pub(super) fn pass(&mut self, scene: Scene<'_>, entry: &Entry<'_>, walk: Walk) {
        if !scene.is_live(entry) {
            return;
        }
        let Some(msg) = self.resolve(scene, entry) else {
            return;
        };
        self.next_entry(scene);
        for i in 0..self.matches.len() {
            let me = self.matches[i];
            let Some(binding) = scene.binding(me.binding_idx) else {
                continue;
            };
            if !self.positions.reads(binding.place.slot, msg.seq, walk) {
                continue;
            }
            if me.queue_id == QueueId(0) {
                self.pass_alone(scene, &msg, me.binding_idx);
            } else {
                self.pass_member(scene, &msg, me.binding_idx);
            }
        }
        self.settle_groups(&msg);
    }

    /// A subscription with a place of its own.
    fn pass_alone(&mut self, scene: Scene<'_>, msg: &Message<'_>, b: u32) {
        let binding = &scene.snap.bindings[b as usize];
        let place = binding.place;
        let has_copy = self.copied[binding.group_idx as usize] == self.entry_no;
        if (has_copy && binding.fire_and_forget)
            || self.positions.covered(place.slot, msg.seq, msg.subject)
        {
            return;
        }
        if has_copy {
            self.share_copy(scene, msg, b);
            return;
        }
        match self.give(scene, msg, b) {
            Ok(()) => {}
            Err(Refusal::NoRoom) => self.positions.stop(place.slot, msg.seq),
            Err(Refusal::Limited(wait)) => {
                if !self.hold(place, msg.seq, wait) {
                    self.positions.stop(place.slot, msg.seq);
                }
            }
        }
    }

    /// The client hands the copy its socket got to this subscription too, so
    /// it owes an ack as well. Without credit for that there is nothing to do.
    fn share_copy(&mut self, scene: Scene<'_>, msg: &Message<'_>, b: u32) -> bool {
        let binding = &scene.snap.bindings[b as usize];
        let shares = !binding.fire_and_forget && self.has_credit(scene, msg, binding).is_ok();
        if shares {
            self.hand(scene, msg, b);
        }
        shares
    }

    fn pass_member(&mut self, scene: Scene<'_>, msg: &Message<'_>, b: u32) {
        let binding = &scene.snap.bindings[b as usize];
        let (queue, slot) = (binding.queue_id, binding.place.slot);
        if self.served.contains(&queue) {
            return;
        }
        if self.positions.covered(slot, msg.seq, msg.subject) {
            self.served.push(queue);
            return;
        }
        match self.give(scene, msg, b) {
            Ok(()) => self.served.push(queue),
            Err(why) => self.turned.push(Turned { queue, slot, why }),
        }
    }

    /// Groups in which nobody took it: one place holds it back when a limit
    /// was in the way, and otherwise those that wanted it wait in front of it.
    fn settle_groups(&mut self, msg: &Message<'_>) {
        for i in 0..self.turned.len() {
            let Turned { queue, slot, why } = self.turned[i];
            if let Refusal::Limited(wait) = why {
                let place = self.positions.at(slot).def.id;
                if !self.served.contains(&queue) && self.hold(place, msg.seq, wait) {
                    self.served.push(queue);
                }
            }
        }
        for i in 0..self.turned.len() {
            let Turned { queue, slot, .. } = self.turned[i];
            if !self.served.contains(&queue) {
                self.positions.stop(slot, msg.seq);
            }
        }
    }

    fn hold(&mut self, place: PlaceId, seq: u64, wait: Wait) -> bool {
        let held = self.positions.hold(place.slot, seq, wait);
        if held {
            self.notices.held(place, seq);
        }
        held
    }

    // ── What is owed ────────────────────────────────────────────────────

    /// Give `entry` again, for the place in `slot`.
    pub(super) fn pass_owed(&mut self, scene: Scene<'_>, entry: &Entry<'_>, slot: u32) -> Fate {
        if !scene.is_live(entry) {
            return Fate::Done;
        }
        let (mut wait, mut turned_away) = (Wait::Nobody, false);
        let Some(msg) = self.resolve(scene, entry) else {
            return Fate::Waits { wait, turned_away };
        };
        self.next_entry(scene);
        for i in 0..self.matches.len() {
            let me = self.matches[i];
            let Some(binding) = scene.binding(me.binding_idx) else {
                continue;
            };
            if !self.takes_for(binding, slot, msg.seq) {
                continue;
            }
            match self.give(scene, &msg, me.binding_idx) {
                Ok(()) => {
                    self.share_owed(scene, &msg, binding);
                    let here = binding.place.slot == slot && !binding.fire_and_forget;
                    return if here { Fate::Given } else { Fate::Done };
                }
                Err(Refusal::Limited(limited)) => wait = limited,
                Err(Refusal::NoRoom) => {
                    turned_away = true;
                    if wait == Wait::Nobody {
                        wait = Wait::Fresh;
                    }
                }
            }
        }
        Fate::Waits { wait, turned_away }
    }

    /// May `binding` be given what the place in `slot` owes?
    fn takes_for(&self, binding: &ActiveBinding, slot: u32, seq: u64) -> bool {
        if binding.place.slot == slot {
            return true;
        }
        let own = self.positions.at(binding.place.slot);
        let queue = binding.queue_id != QueueId(0);
        own.def.addressee == self.positions.at(slot).def.addressee
            && self.positions.shares_owed(slot)
            // Of what came after it joined, a subscription had its own copy.
            && (queue || (own.def.acks && seq < own.def.joined))
    }

    /// Siblings on the socket that owe the same message are served by the
    /// same copy.
    fn share_owed(&mut self, scene: Scene<'_>, msg: &Message<'_>, given: &ActiveBinding) {
        if given.queue_id != QueueId(0) || self.positions.at(given.place.slot).is_alone() {
            return;
        }
        for i in 0..self.matches.len() {
            let me = self.matches[i];
            let Some(b) = scene.binding(me.binding_idx) else {
                continue;
            };
            let sibling = b.group_idx == given.group_idx && b.place != given.place;
            if sibling
                && self.positions.at(b.place.slot).owed.contains(msg.seq)
                && self.share_copy(scene, msg, me.binding_idx)
            {
                self.positions.at_mut(b.place.slot).owed.settle(msg.seq);
            }
        }
    }

    // ── One copy ────────────────────────────────────────────────────────

    #[inline]
    fn has_credit(
        &self,
        scene: Scene<'_>,
        msg: &Message<'_>,
        b: &ActiveBinding,
    ) -> Result<(), Refusal> {
        if !scene.has_window(b) {
            return Err(Refusal::NoRoom);
        }
        let hash = msg.hash;
        match limit_of(&self.limits, b.consumer_id) {
            Some(max) if !b.fire_and_forget && !self.counts.can(b.consumer_id, hash, max) => {
                Err(Refusal::Limited(Wait::Limited { hash }))
            }
            _ => Ok(()),
        }
    }

    /// Put a copy for binding `b` on its way.
    fn give(&mut self, scene: Scene<'_>, msg: &Message<'_>, b: u32) -> Result<(), Refusal> {
        let binding = &scene.snap.bindings[b as usize];
        self.has_credit(scene, msg, binding)?;
        let (conn, stream) = (binding.connection_id, msg.stream);
        let frame = match self.frames.find(conn, stream) {
            Some(frame) => frame,
            None => {
                let permit = self.writers.reserve(binding).ok_or(Refusal::NoRoom)?;
                self.frames.open(conn, stream, permit)
            }
        };
        self.frames.push(
            frame,
            DeliveryEntry {
                consumer: binding.consumer_id,
                seq: msg.seq,
                sub_id: binding.external_sub_id,
                subject: msg.subject,
                reply_to: msg.reply_to,
                payload: msg.payload,
            },
        );
        self.copied[binding.group_idx as usize] = self.entry_no;
        if binding.queue_id != QueueId(0) {
            self.turns.took(binding.queue_id, binding.subscription_id);
        }
        if !binding.fire_and_forget {
            self.hand(scene, msg, b);
        }
        Ok(())
    }

    /// Binding `b` will ack this: it takes credit until then.
    fn hand(&mut self, scene: Scene<'_>, msg: &Message<'_>, b: u32) {
        let binding = &scene.snap.bindings[b as usize];
        let (consumer, queue) = (binding.consumer_id, binding.queue_id);
        scene.counters.inc_inflight(consumer.0, queue.0);
        let max = limit_of(&self.limits, consumer).unwrap_or(u32::MAX);
        self.counts.inc(consumer, msg.hash, max);
        let entry = DeliveredEntry {
            seq: msg.seq,
            subject_hash: msg.hash,
            round: scene.round,
        };
        self.notices.given(b, entry);
    }
}
