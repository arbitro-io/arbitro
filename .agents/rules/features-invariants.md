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
   - *Invariant*: A fanout consumer is in no queue (`QueueId(0)`), whatever its group.
2. **Queue (`DeliverMode::Queue`)**: Round-robin across bindings with the same `QueueId`.
   - *Invariant*: All members must share the same `group` and `stream_id`.
   - *Invariant*: Asked first is the one after the last that took a message (`drain/turns.rs`), never one picked by `seq`: the whole shard counts on with that.
3. **`max_subject_inflight`**: Caps outstanding deliveries per `(consumer, subject)`.
   - *Invariant*: Only with `AckPolicy::Explicit`. With `None` nothing would free a full subject, so `catalog/consumers.rs` drops the limits. It drops one of `0` too: that is no limit.
   - *Invariant*: Set at creation. Creating the consumer again with another configuration is `InvalidConsumerConfig`, and the old one stays.
4. **`max_inflight`**: Total outstanding pendings per `ConsumerId`.
   - *Invariant*: Only with `AckPolicy::Explicit`. `0` on the wire is `DEFAULT_MAX_INFLIGHT` (`arbitro-proto`), 1000: a reply waits behind what the client has not taken yet, so a whole backlog must not go out at once. The clients never send that `0`, a broker up to 0.8.0 takes it for no limit. Services and workflows have the same default. With `None` there is no limit, `u32::MAX` in the engine.
5. **Pause / Resume**: Sets `paused = true` on bindings.
   - *Invariant*: Cached on `ActiveBinding`. Paused consumers still accumulate pendings already in-flight.
6. **Ack / Nack**: `Ack` removes pending; `Nack` flags for redelivery.
   - *Invariant*: An entry names its subscription (`sub_id`), or is a bare seq. A bare seq means the copy of the connection that sent it; in a group, else that of another member. Independent subscribers never answer for each other.
   - *Invariant*: An `Ack` or `BatchAck` is answered only with `flag::ACK_REQ`: a `RepOk` with how many of its entries were in flight, sent once the shard released them. `AckBatch` counts the same in `accepted`.
   - *Invariant*: What was acked does not come back, whoever else reads the stream and whether the broker restarted or not.
   - *Invariant*: What some place stepped over is finished, or open at a place that still exists. A place takes over only what it has come past itself (`drain/position/kin.rs`), and `Ledger::sweep` keeps one that owes something. The price: of what a fanout sibling left, it may be given one it had already.
7. **Retention**: `max_age_secs`, `max_msgs`, `max_bytes`, `work_queue`. `0` is no limit.
   - *Invariant*: Delivery checks the age itself; the sweep in `shard/retention.rs` frees the space later.
   - *Invariant*: Quota check, append and eviction happen under one store lock (`shard/append.rs`).
   - *Invariant*: A `msg_id` counts as seen only if its message was stored.
   - *Gap*: `interest` is accepted and behaves like `limits`. `catalog/streams.rs` warns about it, as about `replicas`.
8. **AckPolicy::None (Fire-and-forget)**: Saves ~8MB heap and ~20 ns/msg.
   - *Invariant*: Limits are effectively disabled (no acks to decrement).
9. **Deletion**: `delete_stream` / `delete_consumer`.
   - *Invariant*: `retire_binding` MUST decrement inflight counters to avoid credit leaks. Deleting a stream deletes its consumers.

## Creating what is already there
- **Stream**, same name and filter: succeeds, and it gets the new limits. Another filter is refused. `StreamAlreadyExists` is only for another name with the same hash.
- **Consumer**, same configuration: succeeds. Another one: `InvalidConsumerConfig`. `ConsumerAlreadyExists` is only for no id left, or the quota of the connection.
- `upsert_stream` / `upsert_consumer` of the client do the same, and tell whether it is new.
- An ack of a seq that is not pending changes nothing and is no error: a client repeats its acks after a reconnect.
