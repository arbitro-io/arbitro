---
description: Shard ownership, channels, Gate, shutdown — INVIOLABLE
---

# CONCURRENCY AND OWNERSHIP

`arbitro-server` is the only crate with async tasks and channels. Routing is
`stream_id.raw() % shard_count`: every operation on a stream lands on one shard.

## Each shard is two tasks (`shard/worker.rs`, spawned in `shard/router.rs`)

| Task | Owns | Never does |
|---|---|---|
| `CommandWorker` | `ArbitroEngine`, bindings, ack floors, the timing wheel, DLQ counts | deliver frames |
| `DrainWorker` | `DrainScratch`, per-(consumer, subject) inflight | touch the engine or the command channel |

What a task owns is a plain field. No `Arc<Engine>`, no lock around the engine,
no accessor or `Option` standing in for a field. If something cannot be
reached, the problem is ownership: move the construction.

Publish does not go through either task. The connection's dispatch
(`transport/dispatch_v2.rs`) appends to the shard's `SharedStore` under its
lock and then rings the Gate.

## Channels

| Channel | Direction | Type |
|---|---|---|
| commands | transport → `CommandWorker` | `tokio::mpsc`, `ARBITRO_CHANNEL_CAPACITY` (4096) |
| replies | `CommandWorker` → caller | `oneshot`, consumed inside the handler, never stored |
| `NotifyRing` | drain → command | kit `Mpsc`, 8192 |
| `DrainEventRing` | command → drain | kit `Ring` |

- Commands use `send().await`. A full channel blocks the sender on purpose:
  never `try_send` to drop a command, never raise the capacity to hide slowness.
- A refused `try_send` on either ring must be handled or counted in
  `SilentDrops`. It is never discarded.
- Never shard → shard. The router never buffers and never reads payloads.

## Gate (`arbitro_common::Gate`)

An `AtomicBool` plus `tokio::sync::Notify`. No threads, no worker registration.

- `release()` rings it: every append (publish, delayed, replication) and every
  command that can unblock a delivery (ack, nack, bind, resume, rewind).
- `acquire().await` waits at 0% CPU. No spin loops.
- `lock()` closes it. **Only the drain closes it**, and only after a cycle that
  found nothing to deliver. Everyone else only rings.
- Release after an ack or nack only if work was accepted or requeued.

## Shutdown

1. `ShardCommand::Shutdown` to each shard; `running` goes false and the Gate is
   released so a waiting drain observes it.
2. Tasks exit on their own and are awaited. Never abort one.
3. Idempotent. Every inner loop checks `running`.

## Across roles

- Commands never deliver. The drain never replies to a client.
- Structural change → update the engine → publish the new snapshot. State is
  consistent before the handler returns.
- Slow work in one role must not delay another: no `fsync` in a shard task.
