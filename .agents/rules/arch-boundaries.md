---
description: Crate boundaries and module responsibilities — INVIOLABLE
---

# CRATE BOUNDARIES

The server is the **async coordination layer** between transport and the sync engine. The engine owns nothing async.

## WHO OWNS WHAT

| Crate | Owns | Never Owns |
|---|---|---|
| `arbitro-engine` | Demand, credits, bindings, match tables, subject matching | async, channels, I/O, message storage |
| `arbitro-server` | Shard routing, tasks, channels, delivery, frame dispatch | Engine logic |
| `arbitro-store` | Journal persistence (append, read, purge) | Routing, delivery, matching |
| `arbitro-proto` | Wire protocol, action codes, zerocopy metadata | Engine logic, transport logic |
| `arbitro-common`| `Gate`, timing wheels, `NameRegistry`, `IdPool`, `SharedClock` | Engine logic, inflight tracking |
| `arbitro-client-tokio` | The reference client. The server crate links it only for the `arbitroctl` binary | Broker logic |

## ONE HOME PER CONCEPT — SEARCH HERE FIRST

| Concept | Its only home |
|---|---|
| Subject matching, `SubjectTrie` | `arbitro_engine_v2::common::{subject, trie}` (crate `arbitro-engine`, imported under that name) |
| Config enums | Wire: `arbitro_proto::config`. Runtime: `arbitro_engine_v2::types`. `AckPolicy` and `DeliverMode` exist in both, and `FsyncPolicy` in the server and the store: known twins, do not add a third |
| Hasher | `foldhash` |
| Drain doorbell | `arbitro_common::Gate` |
| Broker timers | `arbitro_common::HierarchicalTimingWheel`, tick `WHEEL_TICK_MS`. `TimingWheel` is for idempotency only. The planned replacement is `arbitro_kit::scheduler`; do not write another |
| Channels | `arbitro_kit::{stream, route}` |
| How far a consumer got | `shard/ledger.rs` (command worker) and `shard/drain/position.rs` (drain), both of the places in `shard/place.rs`. Saved as `arbitro_common::Progress` |
| Frames a full writer refused | `ConnectionRegistry::dropped_frames` |
| Answering a request | `Answer` in `transport/dispatch/mod.rs`. A handler returns it; it does not send `RepOk` or `RepError` itself |
| Changing the catalog | `catalog::apply`: one change at a time, checked, carried out and written down |
| Replacing a file, so that a power cut leaves the old one or the new one | `arbitro_store::replace_file` |
| Crypto provider of TLS | Named on every `builder_with_provider`: `common/pem.rs` in the broker, `conn/dial.rs` in the client. Never the process default |

## CONFIG TYPE MAPPING (proto → engine)

Convert at the boundary; never import both simultaneously.
```rust
fn map_stream_config(wire: &proto::config::StreamConfig) -> engine::catalog::StreamConfig {
    engine::catalog::StreamConfig { id: StreamId(wire.stream_id), name: wire.name.to_vec() }
}
```

## MODULE RESPONSIBILITIES

| Module | Responsibility | Depends On |
|---|---|---|
| `shard/command.rs` | `ShardCommand` enum + reply types | `arbitro-engine` |
| `shard/worker.rs` | `CommandWorker`: owns the engine. Its methods are spread over the modules below, by subject | `arbitro-engine`, `arbitro-store` |
| `shard/{acks,subscriptions,handlers,lifecycle}.rs` | One method per command | `worker` |
| `shard/deliveries.rs` | News from the drain, and what an engine change means to it | `worker`, `ledger`, `outbox` |
| `shard/timers.rs` | Ack deadlines, delayed nacks, everything periodic | `worker` |
| `shard/place.rs` | A *place*: where one subscriber, or one group, stands in the store | — |
| `shard/ledger.rs`, `shard/open_seqs.rs` | Per place, what was given and is not finished | `place`, `siblings` |
| `shard/siblings.rs` | The places of one addressee, found by filter | `place`, `SubjectTrie` |
| `shard/outbox.rs`, `shard/snapshot.rs` | What the command worker says to the drain, in order | `drain_events`, `shared` |
| `shard/drain/mod.rs` | `DrainWorker`: waits for the gate, runs cycles | `cycle` |
| `shard/drain/cycle.rs` | One cycle: what is owed, who is behind, who is in step | `dispatch`, `arbitro-store` |
| `shard/drain/dispatch.rs` | Who gets a message | `position`, `writers`, `notices`, `accumulator` |
| `shard/drain/turns.rs` | Which member of a group is asked first | engine types |
| `shard/drain/{position,owed}.rs` | Per place, what comes next and what has to be given again | `place`, `families` |
| `shard/drain/families.rs` | The places of one addressee, asked once for all of them | `place`, `siblings` |
| `shard/accumulator.rs` | Packs one cycle's deliveries into `RepBatch` frames | `arbitro-proto` |
| `shard/retention.rs` | Drops what a stream may not keep (age, quota, birth seq) and frees the space | `worker`, `arbitro-store` |
| `shard/idempotency.rs` | Per-shard dedup tracker | `arbitro-engine` |
| `shard/consumer_subjects.rs` | Drain-owned per-(consumer,subject) inflight | — |
| `shard/drain_events.rs` | SPSC ring (command → drain) | — |
| `shard/handle.rs` | `ShardHandle`: async API w/ oneshot replies | `command`, `tokio::sync` |
| `shard/router.rs` | `ShardRouter`: spawn shards, route by stream_id | `handle`, `worker` |
| `shard/append.rs` | The only way a client's message enters a store, published now or for later: quota, append, count, ring | `router`, `arbitro-store` |
| `shard/traffic.rs` | Counts of what went through a shard | `arbitro-engine` |
| `shard/list_cache.rs` | What the list commands answered, for a second | `router` |
| `shard/shared.rs` | `SharedCounters` + `DrainSnapshot` + ring types | — |
| `transport/dispatch/mod.rs` | The `match` on the action, `Request` and `Answer` | the handlers below |
| `transport/dispatch/publish.rs` | HOT publish frames: validation, dedup | `router`, `idempotency`, `shard/append` |
| `transport/dispatch/acks.rs` | HOT acks and nacks, and how far a consumer got | `router` |
| `transport/dispatch/{subscribe,manage,cron}.rs` | COLD: one function per action | `router`, `catalog`, `cron` |
| `transport/listener.rs` | The accept loop. Holds the task of every connection | `connection`, `socket` |
| `transport/connection.rs` | One connection from HELLO to its last frame: handshake, rate limit, keepalive, and what it held once it ends | `dispatch`, `registry` |
| `transport/writer.rs` | The task that writes what is queued for a connection, and closes its socket | `common::session` |
| `transport/socket.rs`, `transport/tls.rs` | Plain or TLS, the same two halves | `tokio-rustls` (feature-gated) |
| `transport/registry.rs` | `ConnectionRegistry`: who is connected, by id | `common::session`, `writer` |
| `common/session.rs` | `Session`: the queue of a connection, and the only way to close it | `tokio::sync` |
| `delayed/` | Messages published for later: the journal, its file, and storing them when due | `router`, `shard/append` |
| `observe/` | The log summary, `/health`, `/ready`, `/metrics`, the `SIGUSR1` dump | `router`, `registry` |
| `catalog/mod.rs` | `apply`: every change of the streams and consumers | `router` |
| `catalog/{streams,consumers}.rs` | Creating, restoring and deleting one, and going back when that fails | `rules`, `metadata_log`, `router` |
| `catalog/rules/` | Which filters a stream, a consumer or a subscription may have | — |
| `catalog/{metadata_log,records,compaction}.rs` | What the next start has to know, its records, and the shortest log that says it | `persistence/command_log` |
| `catalog/{replay,progress}.rs` | Reading the log back; writing down how far consumers got | `metadata_log` |
| `persistence/command_log.rs` | A file of records that only grows | `arbitro-store` |
| `persistence/recovery.rs` | The publish ids seen, from the stored messages | `router` |
| `persistence/shard_marker.rs` | Refuses a directory written with another number of shards | `arbitro-store` |
| `common/pem.rs` | Certificates and keys from their files, and the one crypto provider | `tokio-rustls` (feature-gated) |
| `config/mod.rs`, `config/env.rs` | Every setting, its default, and its name in the environment | — |
| `logging.rs` | Starts the log. `SIGHUP` turns its details on and off | — |
| `cron.rs` | Schedules, and which connection a due cron goes to | `transport/registry` |
| `cluster/boot.rs` | Starts the raft node and the replication, when there are peers | `cluster/*` |
| `cluster/agreement.rs` | Has the cluster agree on a change of the catalog, and carries out what it agreed on | `catalog`, `arbitro-raft` |
| `server.rs` | Puts the broker together, starts it and stops it. No protocol, no loop of its own | every module above |

### Dependency direction (strict)
`handle -> command -> engine` | `router -> handle, worker, drain, shared` | `catalog -> router, persistence` | `transport -> proto, router, catalog, common`. No circular dependencies.

## ADDING NEW OPERATIONS
1. **Search first**: `ShardCommand`, the `handle_*` functions and the action codes in `arbitro-proto`. Extending a variant beats adding one.
2. Action code and frame in `arbitro-proto`.
3. Engine logic, if any, in `arbitro-engine`.
4. Variant in `shard/command.rs`, `handle_*` in `shard/handlers.rs`, async method in `shard/handle.rs`.
5. An arm in `transport/dispatch/mod.rs` and a handler beside it. If it changes the catalog, a `catalog::Change`; filter rules go in `catalog/rules/`.
6. A row in `scripts/parity-map.json` if clients expose it.
