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
| Lost-message counters | `common/silent_drops.rs` |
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
| `shard/worker.rs` | `DrainWorker` + `CommandWorker`, one task each; the latter owns the engine | `arbitro-engine`, `arbitro-store` |
| `shard/accumulator.rs` | Packs one cycle's deliveries into `RepBatch` frames | `arbitro-proto` |
| `shard/ack_floor.rs` | Per-consumer contiguous-acked floor | — |
| `shard/drain.rs` | `drain_read` / `drain_deliver` for the DrainWorker | `worker`, `arbitro-store` |
| `shard/handlers.rs` | Per-command handler impls on `CommandWorker` | `worker`, `arbitro-engine` |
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
| `common/silent_drops.rs` | H10 silent-drop counters (Arc<atomics>) | — |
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
