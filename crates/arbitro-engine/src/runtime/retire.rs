//! `retire_binding` primitive — shared by `delete_stream`,
//! `delete_consumer`, `mark_connection_dead` and `unsubscribe`.
//!
//! Level 7 — depends on context, catalog, inflight.

use crate::context::EngineContext;
use crate::events::{DeltaEvents, Released};
use crate::types::BindingId;

/// Take a binding out of the catalog and release what it held in flight.
/// Its subscription stays, ready for another connection.
pub fn unbind(ctx: &mut EngineContext, binding_id: BindingId, events: &mut DeltaEvents) {
    let Some(binding) = ctx.catalog.retire_binding(binding_id, events) else {
        return;
    };
    for pending in binding.pending.values() {
        events.released.push(Released {
            binding_id,
            consumer_id: binding.consumer_id,
            queue_id: binding.queue_id,
            subject_hash: pending.subject_hash,
            seq: pending.seq,
        });
        ctx.inflight
            .dec_pending(binding.consumer_id.raw(), binding.queue_id.raw());
    }
}

/// `unbind`, and forget the subscription too: whoever comes back subscribes
/// under a new id, so its match entries would be walked for nothing.
pub fn retire_binding(ctx: &mut EngineContext, binding_id: BindingId, events: &mut DeltaEvents) {
    let subscription = ctx.catalog.binding(binding_id).map(|b| b.subscription_id);
    unbind(ctx, binding_id, events);
    if let Some(id) = subscription {
        // Absent only when the subscription was never registered: nothing to forget.
        let _ = ctx.catalog.remove_subscription_entity(id);
    }
}

/// Retire each of `ids`. One that is gone already is skipped.
pub fn retire_bindings(ctx: &mut EngineContext, ids: &[BindingId], events: &mut DeltaEvents) {
    for &id in ids {
        retire_binding(ctx, id, events);
    }
}

/// Retire all bindings for a stream.
pub fn retire_bindings_for_stream(
    ctx: &mut EngineContext,
    stream_id: crate::types::StreamId,
    events: &mut DeltaEvents,
) {
    let ids = ctx.catalog.bindings_for_stream(stream_id).to_vec();
    retire_bindings(ctx, &ids, events);
}

/// Retire all bindings for a consumer.
pub fn retire_bindings_for_consumer(
    ctx: &mut EngineContext,
    consumer_id: crate::types::ConsumerId,
    events: &mut DeltaEvents,
) {
    let ids = ctx.catalog.bindings_for_consumer(consumer_id).to_vec();
    retire_bindings(ctx, &ids, events);
}

/// Retire all bindings for a connection.
pub fn retire_bindings_for_connection(
    ctx: &mut EngineContext,
    connection_id: crate::types::ConnectionId,
    events: &mut DeltaEvents,
) {
    let ids = ctx.catalog.bindings_for_connection(connection_id).to_vec();
    retire_bindings(ctx, &ids, events);
}
