---
description: Shard ownership, channels, Gate, shutdown — INVIOLABLE
---

# CONCURRENCY AND OWNERSHIP

`arbitro-server` is the only crate with async tasks and channels. Routing is
`stream_id.raw() % shard_count`: every operation on a stream lands on one shard.

## Each shard is two tasks (spawned in `shard/router.rs`)

| Task | Owns | Never does |
|---|---|---|
| `CommandWorker` (`shard/worker.rs`) | `ArbitroEngine`, bindings, `Ledger`, `Outbox`, the timing wheel, nack counts | deliver frames |
| `DrainWorker` (`shard/drain/`) | `Positions`, `Writers`, open frames, per-(consumer, subject) inflight | touch the engine or the command channel |

There is no cursor of the shard. Each subscriber stands at its own *place*
(`shard/place.rs`): nothing one of them does moves another.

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
- Nothing said on either ring may be lost: a message nobody accounts for is
  never given again. The drain waits for room (`drain/notices.rs`), the command
  worker keeps what does not fit, in order (`outbox.rs`).
- A snapshot is published only when everything said before it is in the ring,
  and the drain loads it before it empties the ring. Both orders matter.
- The drain sends its notices before the frames: an ack never overtakes the
  news of what it acks. A command that reads what is in flight calls
  `drain_notifications()` first.
- Never shard → shard. The router never buffers and never reads payloads.

## Gate (`arbitro_common::Gate`)

An `AtomicBool` plus `tokio::sync::Notify`. No threads, no worker registration.

- `release()` rings it: every append (publish, delayed, replication) and every
  command that can unblock a delivery (ack, nack, bind, resume). The command
  worker rings it in one spot, `tell_drain`, when there is news.
- `acquire().await` waits at 0% CPU. No spin loops.
- `lock()` closes it. **Only the drain closes it**, at the top of a cycle and
  before it reads anything, `running` included: whoever opens it later wrote
  first. Everyone else only rings.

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
