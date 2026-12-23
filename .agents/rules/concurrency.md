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
(`transport/dispatch/publish.rs`) appends to the shard's `SharedStore` under its
lock and then rings the Gate.

## Channels

| Channel | Direction | Type |
|---|---|---|
| commands | transport → `CommandWorker` | `tokio::mpsc`, `ARBITRO_CHANNEL_CAPACITY` (4096) |
| replies | `CommandWorker` → caller | `oneshot`, consumed inside the handler, never stored. Acks and nacks have none: nobody waits for what nobody reads, up to `Session::room_for_acks` |
| frames of a connection | everyone → its writer | `tokio::mpsc`, `ARBITRO_WRITE_BUFFER_CAP` (8192) |
| `NotifyRing` | drain → command | kit `Mpsc`, 8192 |
| `DrainEventRing` | command → drain | kit `Ring` |

- Commands use `send().await`. A full channel blocks the sender on purpose:
  never `try_send` to drop a command, never raise the capacity to hide slowness.
- The next frame is read once the answer to the last one is queued
  (`Peer::answer_in_turn`). A peer that does not read is not read either; it is
  never closed for it before `idle_timeout`, because whatever it had sent by
  then would be lost.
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

In this order (`server.rs::stop`), within `shutdown_timeout`:

1. The connections hear `ServerShuttingDown` and ask for nothing more, and the
   background tasks end.
2. `ShardCommand::Shutdown` to each shard; `running` goes false and the Gate is
   released so a waiting drain observes it. A shard is never aborted: it writes
   down what it knows and closes its store.
3. The last sweep of the consumers' progress, when nobody can move it any more.
4. Whoever is still reading what was left for it, until the time is up.

A task belongs to somebody: `tokio::spawn` whose handle nobody keeps is a task
that nobody can stop. Put it in the `JoinSet` of its owner.

## Across roles

- Commands never deliver. The drain never replies to a client.
- Structural change → update the engine → publish the new snapshot. State is
  consistent before the handler returns.
- Slow work in one role must not delay another: no `fsync` in a shard task or
  under the store lock, unless `ARBITRO_FSYNC_POLICY=every` asks for it. A full
  segment is synced in a thread of its own (`tolerant/sealing.rs`).
