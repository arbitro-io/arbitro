# Architecture

How the broker is put together, and why. What must never be broken when you
change it is in `.agents/rules/`; which module does what, line by line, is in
[`arch-boundaries.md`](../.agents/rules/arch-boundaries.md).

## The parts

| Crate | What it is |
|---|---|
| `arbitro-proto` | The wire protocol: action codes, frame layouts, validation. The contract with every client |
| `arbitro-engine` | Who gets what: subject matching, bindings, credits. Synchronous, no I/O, no locks. Imported as `arbitro_engine_v2` |
| `arbitro-store` | The journal of messages, in memory or on disk |
| `arbitro-common` | What several crates need: the `Gate`, timing wheels, the names of streams and consumers |
| `arbitro-server` | The broker: connections, shards, the catalog, crons, delayed messages, metrics |
| `arbitro-client-tokio` | The Rust client, and the reference for the clients in Go, TypeScript and C |
| `arbitro-e2e` | Tests and benches against a running broker |

`arbitro-kit` (queues and wakeups) and `arbitro-raft` (consensus, only with the
feature `cluster`) are repositories of their own.

## The words

- **Stream**: a name, and a filter of subjects. The filters of two streams never
  overlap.
- **Consumer**: a named reader of a stream. It is in a *group*, whose members
  share the messages, or in *fanout*, where each subscription gets its own copy.
- **Subscription**: what a connection asks of a consumer, with up to 256
  filters. While it lasts, the engine calls it a *binding*.
- **Shard**: the unit of parallelism. A stream lives on one, `id % shard_count`,
  with its consumers and its messages. Shards never talk to each other.
- **Place**: how far a group or a fanout subscription has got in the journal.
- **Seq**: the number of a message. A shard has one sequence for all its streams.

## A shard

```
 connection ── publish ──▶ store (one lock) ──▶ Gate
     │                                            │ wakes
     │ ack, subscribe, create…                    ▼
     ▼                                       DrainWorker ── frames ──▶ connections
 CommandWorker ◀── what was given (NotifyRing) ──┘ ▲
     └──── acks, places, snapshot (DrainEventRing) ┘
```

Two tasks, and each owns what it changes:

- **`CommandWorker`** owns the engine. It takes acks, subscriptions and
  management commands, runs the timers, and remembers what was given and not
  finished (`ledger.rs`).
- **`DrainWorker`** delivers. It owns the places, and counts what is in flight
  for each consumer and subject.

They share the store, a few atomic counters and one snapshot of who is
subscribed to what, which the command worker replaces as a whole. Everything
else is said through two queues, and nothing said there may be lost.

A publish goes through neither. The task of its connection appends to the store
under its lock, rings the `Gate`, and answers. That is why one connection can
publish millions of messages a second while the command worker is busy.

### A place for each reader

Every reader stands at a place of its own, so a slow one does not hold back the
others, and none of them moves another. The drain walks the store once for all
that are in step, and apart for those that are behind. A cycle has a budget for
each of them.

What the drain gave is reported to the ledger, which keeps the seqs that are
still open. An ack closes one. A nack, a lost connection or the end of
`ack_wait` sends it back to the drain, to be given again before anything new.

What nobody acked before its subscription went away stays with its place. In a
group, any other member takes it over once it has read as far itself. In fanout,
only a subscription that had no copy of its own does: what another instance left
waits for it to come back with the same filters. The place is kept until nothing
is open there. A message can come twice that way.

How far each place got is written to the metadata log every 500 ms, together
with what was still open. After a restart only that is given again.

### `max_subject_inflight`

A consumer can say how many messages of one subject may be in flight at once:
one per customer, say, whatever the total. The drain counts per consumer and
subject. A message over the limit is owed, not dropped, and does not stop the
ones behind it. The ack that makes room rings the `Gate`.

It needs `AckPolicy::Explicit`, because nothing else would make room again.

## The way of a message

1. **In.** The connection's task reads a frame and matches on its action. For a
   publish it checks the length of the subject, the permissions, and the
   `msg_id` if the stream has an idempotency window.
2. **Stored.** `shard/append.rs` is the only way into a store. Under one lock it
   checks the quota, makes room or refuses, and appends. This is the only copy
   of the payload.
3. **Answered.** Every publish gets a `RepOk` with its seq, or an error with a
   code. With `ARBITRO_FSYNC_POLICY=every` this waits for the disk.
4. **Matched.** The drain looks up who wants the subject. What a subject
   resolves to is remembered until a subscription changes.
5. **Out.** Messages for one connection are packed into one `RepBatch` frame, up
   to a size limit, and queued for its writer. When a connection reads nothing
   for `ARBITRO_DRAIN_STALL_EVICT_MS` its subscriptions end, and what it had not
   acked goes to the rest of its group.

## Wire protocol

Little-endian. After an 8-byte hello, every frame starts with the same header:

```
[2 action][1 flags][1 entry_flags][4 body length][8 seq]
```

`seq` names a request; its reply carries the same one. The layouts are structs
in `arbitro-proto` with a size assertion, read in place without parsing.

| Family | Actions |
|---|---|
| `0x00` | hello, auth |
| `0x01` | publish, batch, with a reply address |
| `0x02` | deliver, ack, nack, replies |
| `0x03` | subscribe, unsubscribe, batch |
| `0x04`, `0x05` | streams, consumers |
| `0x06` | ping, pong, disconnect |
| `0x07`, `0x08` | crons, delayed publish |
| `0x0A` | how far a consumer got, acks that are answered |

- **Publish**: `[4 stream][2 subject length][2 id length]`, then subject, id and
  payload.
- **Delivery**: a count, then per message `[4 consumer][8 seq][2 subject length]
  [2 reply length][4 data length][4 subscription]`, subject, reply address and
  payload.
- **Ack**: `[8 seq][4 consumer][4 subscription]`. The subscription is what tells
  apart the copies of one message in a fanout.
- What is rare (create, subscribe, list) is JSON.

A stream is named on the wire by a 32-bit hash of its name (`wire_hash_32`), the
same on every node and in every client. A name whose hash is taken is refused.

## Storage

One store per shard, for all its streams. The drain walks one log, whatever the
number of streams, and an append needs one lock.

- **Messages**: segments of 64 MB, mapped into memory. A record has a magic
  byte, its lengths, time, seq, stream and a CRC32. When a segment is full it is
  synced in a thread of its own, and gets an index so that a start does not have
  to read it all.
- **Deleting** marks a message dead. The segment goes when nothing in it lives.
  Of one that is mostly dead, the index in memory keeps only what lives.
- **Metadata**: `metadata.log`, records with a CRC32 for streams, consumers and
  their progress. It is rewritten when it gets long.
- **In memory** when there is no data directory: the same store on anonymous
  memory. For tests and embedding.

What survives which crash is in [DURABILITY.md](DURABILITY.md).

## The catalog

Streams and consumers change in one place, `catalog::apply`: one change at a
time, checked, carried out, and written down before it is answered. If one step
fails, the ones before it are undone. The order matters: internal ids are slots
that are used again, and the next start gives them out in the order of the log.

In a cluster the same change is first agreed on through Raft, and each node then
applies it. Messages are not copied between nodes.

## Stopping

Connections first, then the shards, then the last save of the progress. A client
hears `ServerShuttingDown` and gets what was already on its way.
`ARBITRO_SHUTDOWN_TIMEOUT` bounds all of it.

## Why it is like this

- **Two tasks per shard instead of a lock around the engine.** What has one
  owner needs no lock, and slow management work does not stop deliveries.
- **One log per shard instead of one per stream.** A thousand streams do not
  mean a thousand files, syncs and wakeups. The price is that seqs of a stream
  have gaps, and that deleting is marking.
- **A place per reader instead of one cursor per shard.** With one cursor, a
  consumer that did not ack held back its neighbours, and a new one made all of
  them start over.
- **The engine knows nothing of tasks or sockets.** It is tested as a function:
  a command in, events out.
- **Waiting, never spinning.** The drain sleeps on the `Gate`; an idle broker
  uses no CPU.
