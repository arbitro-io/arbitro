---
description: Contract between arbitro-server and arbitro-engine — INVIOLABLE
---

# ENGINE CONTRACT

The engine is a pure in-memory oracle: sync, `&mut self`, no I/O, no clock. It
does not store messages and does not deliver them. The server does both, tells
the engine what happened, and acts on the answer.

## API (`crates/arbitro-engine/src/lib.rs` is the source of truth)

| Kind | Methods |
|---|---|
| Hot mutation | `execute(&Command) -> DeltaEvents` |
| Hot query, O(1) | `has_demand`, `has_any_demand`, `consumer_has_capacity`, `consumer_inflight` |
| Admin | `create_stream`, `delete_stream`, `create_consumer`, `delete_consumer`, `subscribe`, `unsubscribe`, `pause_consumer`, `resume_consumer`, `open_connection`, `mark_connection_dead` |
| Introspection | `consumer`, `list_streams`, `list_consumers`, `consumer_states_snapshot`, `metrics_arc`, `ctx` (read only) |

`Command` is `Delivered`, `Ack` or `Nack`. Publishes never reach the engine.

## Rules

1. **Never ignore `DeltaEvents`.** It is `#[must_use]`: it says whether to wake
   the drain, retire bindings or release subjects.
2. **Only `CommandWorker` calls it.** The drain reports through `NotifyRing`.
3. **Decrement by what the engine matched**, never by how many entries the
   client sent. Acks repeat.
4. **The server passes timestamps.** The engine never reads a clock.
5. **Do not mirror engine state.** Two copies of one counter drift apart. If
   the engine knows it, ask the engine.
6. **Do not define owned copies of engine types.** `Vec` or `Bytes` only where
   data crosses a channel.
7. Entities exist before any hot call that names them.
8. New behaviour that is not I/O goes in the engine first, then in the server.

## Errors

- Engine error → map to `ErrorCode` and send `RepError`. The shard is healthy.
- `SendError` / `RecvError` on a shard channel → the shard died. Log it loudly;
  never restart it silently.
