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
| Reply frames | `common/reply_v2.rs` |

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
| `shard/ledger.rs`, `shard/open_seqs.rs` | Per place, what was given and is not finished | `place` |
| `shard/outbox.rs`, `shard/snapshot.rs` | What the command worker says to the drain, in order | `drain_events`, `shared` |
| `shard/drain/mod.rs` | `DrainWorker`: waits for the gate, runs cycles | `cycle` |
| `shard/drain/cycle.rs` | One cycle: what is owed, who is behind, who is in step | `dispatch`, `arbitro-store` |
| `shard/drain/dispatch.rs` | Who gets a message | `position`, `writers`, `notices`, `accumulator` |
| `shard/drain/{position,owed}.rs` | Per place, what comes next and what has to be given again | `place` |
| `shard/accumulator.rs` | Packs one cycle's deliveries into `RepBatch` frames | `arbitro-proto` |
| `shard/retention.rs` | Drops what a stream may not keep (age, quota, birth seq) and frees the space | `worker`, `arbitro-store` |
| `shard/idempotency.rs` | Per-shard dedup tracker | `arbitro-engine` |
| `shard/consumer_subjects.rs` | Drain-owned per-(consumer,subject) inflight | — |
| `shard/drain_events.rs` | SPSC ring (command → drain) | — |
| `shard/handle.rs` | `ShardHandle`: async API w/ oneshot replies | `command`, `tokio::sync` |
| `shard/router.rs` | `ShardRouter`: spawn shards, route by stream_id | `handle`, `worker` |
| `shard/shared.rs` | `SharedCounters` + `DrainSnapshot` + ring types | — |
| `transport/dispatch_v2.rs` | v2 frame dispatch and the COLD mgmt handlers | `arbitro-proto`, `router` |
| `transport/publish.rs` | HOT publish frames: quota, dedup, append. The only place a client publish enters a store | `router`, `idempotency`, `arbitro-store` |
| `transport/registry.rs` | `ConnectionRegistry` + per-conn writer tasks | `tokio::sync`, `common::session` |
| `transport/tls.rs` | Optional TLS acceptor | `tokio-rustls` (feature-gated) |
| `common/reply_v2.rs` | RepOk / RepError builders | `transport::registry` |
| `common/session.rs` | `Session`, `ConnIdGen`, write-buffer cap | `tokio::sync` |
| `persistence/command_log.rs` | Optional metadata journal | `arbitro-store` |
| `persistence/recovery.rs` | `ReplayApplier` for startup replay | `command_log`, `router` |
| `server.rs` | Accept loop, keepalive, metrics_loop, shutdown | every module above |

### Dependency direction (strict)
`handle -> command -> engine` | `router -> handle, worker, drain, shared` | `transport -> proto, router, common`. No circular dependencies.

## ADDING NEW OPERATIONS
1. **Search first**: `ShardCommand`, the `handle_*` functions and the action codes in `arbitro-proto`. Extending a variant beats adding one.
2. Action code and frame in `arbitro-proto`.
3. Engine logic, if any, in `arbitro-engine`.
4. Variant in `shard/command.rs`, `handle_*` in `shard/handlers.rs`, async method in `shard/handle.rs`.
5. Dispatch in `transport/dispatch_v2.rs`, validation in `transport/rules/`.
6. A row in `scripts/parity-map.json` if clients expose it.
