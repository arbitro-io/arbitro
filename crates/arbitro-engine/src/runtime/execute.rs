//! Kernel dispatch — apply a `Command` to the engine state.
//!
//! Level 7. The single hot-path entry point that the shard drainer and
//! inbound translator call. Every mutation of engine state flows through
//! here. Returns `DeltaEvents` so the worker can react (re-arm gate,
//! clean up tx handles, etc.).
//!
//! Rule compliance:
//! - `Ordering::Relaxed` — metrics have no ordering deps.
//! - `&mut EngineContext` respects the single-writer invariant.

use std::sync::atomic::Ordering;

use crate::catalog::Pending;
use crate::command::{AckEntry, Command, DeliveredEntry, DropReason};
use crate::context::EngineContext;
use crate::events::{DeltaEvents, Released};
use crate::types::{BindingId, ConnectionId, ConsumerId, QueueId};

/// Dispatch a single command. Returns events for the worker.
///
/// Hot path. Must be branch-predictable and alloc-free at steady state.
#[inline]
pub fn apply(ctx: &mut EngineContext, cmd: &Command<'_>) -> DeltaEvents {
    let mut events = DeltaEvents::default();

    match *cmd {
        Command::Delivered {
            binding_id,
            entries,
            ..
        } => {
            ctx.metrics
                .claim_entries_delivered
                .fetch_add(entries.len() as u64, Ordering::Relaxed);
            delivered(ctx, binding_id, entries);
        }

        Command::Ack {
            conn_id,
            consumer_id,
            entries,
        } => {
            let missing = release(ctx, conn_id, consumer_id, entries, &mut events);
            let m = &ctx.metrics;
            m.ack_accepted
                .fetch_add(entries.len() as u64, Ordering::Relaxed);
            m.ack_not_found.fetch_add(missing, Ordering::Relaxed);
        }

        Command::Nack {
            conn_id,
            consumer_id,
            entries,
        } => {
            let missing = release(ctx, conn_id, consumer_id, entries, &mut events);
            let m = &ctx.metrics;
            m.nack_accepted
                .fetch_add(entries.len() as u64, Ordering::Relaxed);
            m.nack_not_found.fetch_add(missing, Ordering::Relaxed);
        }

        Command::PublishAccepted { .. } => {
            ctx.metrics
                .publish_entries_accepted
                .fetch_add(1, Ordering::Relaxed);
        }

        Command::Tombstone { reason, .. } => {
            let m = &ctx.metrics;
            let counter = match reason {
                DropReason::Expired => &m.entries_expired,
                DropReason::Tombstoned => &m.entries_tombstoned,
                DropReason::NoSubscribers => &m.publish_no_match,
            };
            counter.fetch_add(1, Ordering::Relaxed);
        }
    }

    events
}

/// Dispatch a slice of commands in order.
#[inline]
pub fn apply_batch(ctx: &mut EngineContext, cmds: &[Command<'_>]) -> DeltaEvents {
    let mut events = DeltaEvents::default();
    for cmd in cmds {
        events.merge(apply(ctx, cmd));
    }
    events
}

/// Put `entries` in flight on `binding_id`. A fire-and-forget binding holds
/// nothing: its acks never arrive.
#[inline]
fn delivered(ctx: &mut EngineContext, binding_id: BindingId, entries: &[DeliveredEntry]) {
    let Some(binding) = ctx.catalog.binding_mut(binding_id) else {
        return;
    };
    if binding.fire_and_forget {
        return;
    }
    let (consumer, queue) = (binding.consumer_id.raw(), binding.queue_id.raw());
    for entry in entries {
        // ROB-12: a seq already in flight here is not in flight twice.
        if binding.pending.contains_key(&entry.seq) {
            continue;
        }
        binding.pending.insert(
            entry.seq,
            Pending {
                seq: entry.seq,
                subject_hash: entry.subject_hash,
                round: entry.round,
            },
        );
        ctx.inflight.inc_pending(consumer, queue);
    }
}

/// Take `entries` out of flight. Returns how many were not in flight.
#[inline]
fn release(
    ctx: &mut EngineContext,
    conn_id: ConnectionId,
    consumer_id: ConsumerId,
    entries: &[AckEntry],
    events: &mut DeltaEvents,
) -> u64 {
    // F3+F4: most consumers have 1-3 bindings, no heap alloc per ack batch.
    let mut holders: smallvec::SmallVec<[BindingId; 4]> = smallvec::SmallVec::new();
    if entries.iter().any(|e| e.sub_id == 0) {
        bare_holders(ctx, conn_id, consumer_id, &mut holders);
    }
    let before = events.released.len();
    for entry in entries {
        if entry.sub_id != 0 {
            // (connection, subscription) is a key: no way to reach a binding
            // the connection does not own.
            if let Some(id) = ctx.catalog.binding_id_for_subscription(conn_id, entry.sub_id) {
                release_from(ctx, id, entry, events);
            }
            continue;
        }
        for &id in &holders {
            if release_from(ctx, id, entry, events) {
                break;
            }
        }
    }
    (entries.len() - (events.released.len() - before)) as u64
}

/// Where to look for a seq that names no subscription (`AckBatchReq`, nacks):
/// the connection's own bindings, then the others of a group. Independent
/// subscribers have a copy each, and one never answers for another.
fn bare_holders(
    ctx: &EngineContext,
    conn_id: ConnectionId,
    consumer_id: ConsumerId,
    holders: &mut smallvec::SmallVec<[BindingId; 4]>,
) {
    let bindings = || {
        let ids = ctx.catalog.bindings_for_consumer(consumer_id).iter();
        ids.filter_map(|&id| ctx.catalog.binding(id))
    };
    let own = bindings().filter(|b| b.connection_id == conn_id);
    holders.extend(own.map(|b| b.binding_id));
    let others = bindings().filter(|b| b.connection_id != conn_id && b.queue_id != QueueId(0));
    holders.extend(others.map(|b| b.binding_id));
}

#[inline]
fn release_from(
    ctx: &mut EngineContext,
    binding_id: BindingId,
    entry: &AckEntry,
    events: &mut DeltaEvents,
) -> bool {
    let Some(binding) = ctx.catalog.binding_mut(binding_id) else {
        return false;
    };
    if binding.stream_id != entry.stream_id {
        return false;
    }
    let Some(pending) = binding.pending.remove(&entry.seq) else {
        return false;
    };
    events.released.push(Released {
        binding_id,
        consumer_id: binding.consumer_id,
        queue_id: binding.queue_id,
        subject_hash: pending.subject_hash,
        seq: pending.seq,
    });
    ctx.inflight
        .dec_pending(binding.consumer_id.raw(), binding.queue_id.raw());
    true
}
