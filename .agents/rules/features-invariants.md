---
description: Per-feature invariants and identity rules — INVIOLABLE
---

# FEATURES & INVARIANTS

## Identity model
| ID | Derived from | Allocated at |
|---|---|---|
| `StreamId` on the wire | `wire_hash_32(name)` | Computed by the client |
| `StreamId` inside the broker | A slot of `NameRegistry` | First `CreateStream` |
| `ConsumerId` | `(stream, name)` | First `CreateConsumer` |
| `QueueId` | `(stream_id, group)` | First time tuple is seen |

### CRITICAL: ids are reused
A deleted stream or consumer gives its slot back, and the next one gets it.
Whatever is keyed by id must be cleared on delete, or the new owner inherits
it. Messages are told apart by `created_at_seq`, the stream's birth seq.

## Feature Matrix
1. **Fanout (`DeliverMode::Fanout`)**: Every matching binding receives a copy.
   - *Invariant*: Unique consumer names and distinct groups (shared groups cause silent queueing).
2. **Queue (`DeliverMode::Queue`)**: Round-robin across bindings with the same `QueueId`.
   - *Invariant*: All members must share the same `group` and `stream_id`.
3. **`max_subject_inflight`**: Caps outstanding deliveries per `(consumer, subject)`.
   - *Invariant*: `AckPolicy::Explicit` required. `AckPolicy::None` will wedge immediately.
   - *Gap*: Limit is set at creation; re-creation with different limit fails (`ConsumerAlreadyExists`).
4. **`max_inflight`**: Total outstanding pendings per `ConsumerId`.
   - *Invariant*: `AckPolicy::Explicit` required. `u32::MAX` means unbounded.
5. **Pause / Resume**: Sets `paused = true` on bindings.
   - *Invariant*: Cached on `ActiveBinding`. Paused consumers still accumulate pendings already in-flight.
6. **Ack / Nack**: `Ack` removes pending; `Nack` flags for redelivery.
   - *Invariant*: An entry names its subscription (`sub_id`), or is a bare seq. A bare seq means the copy of the connection that sent it; in a group, else that of another member. Independent subscribers never answer for each other.
   - *Invariant*: What was acked does not come back, whoever else reads the stream and whether the broker restarted or not.
7. **Retention**: `max_age_secs`, `max_msgs`, `max_bytes`, `work_queue`. `0` is no limit.
   - *Invariant*: Delivery checks the age itself; the sweep in `shard/retention.rs` frees the space later.
   - *Invariant*: Quota check, append and eviction happen under one store lock (`transport/publish.rs`).
   - *Invariant*: A `msg_id` counts as seen only if its message was stored.
   - *Gap*: `interest` is accepted and behaves like `limits`.
8. **AckPolicy::None (Fire-and-forget)**: Saves ~8MB heap and ~20 ns/msg.
   - *Invariant*: Limits are effectively disabled (no acks to decrement).
9. **Deletion**: `delete_stream` / `delete_consumer`.
   - *Invariant*: `retire_binding` MUST decrement inflight counters to avoid credit leaks. Deleting a stream deletes its consumers.

## Validation Gaps (Severity Order)
- **AckPolicy::None + Limits**: Accepted at creation but wedges immediately.
- **Stale Config**: Re-creation error leaves old config active.
- **Unknown Ack Seq**: Silently dropped (masks client bugs).
- **Fanout with Groups**: Silently becomes Queue.

## Client API — Idempotent Helpers
- `get_or_create_stream` / `get_or_create_consumer`: Swallow `AlreadyExists` errors.
- Use raw `create_*` for bootstrap flows requiring hard failure on config drift.
