---
description: Everything specific to the engine crate — INVIOLABLE
---

# ENGINE RULES

**Search before you create.** This crate is about 5000 lines. Grep it, then
`arbitro-common`, before adding a helper, a map or a counter.

Performance and testing rules are shared: `arbitro/.agents/rules/performance.md`
and `testing.md`. How the server calls the engine: `engine-contract.md`.

## Purity

- Sync, `&mut self`. No async, threads, locks, channels, I/O or clock. The
  borrow checker is the synchronization. The one exception is
  `EngineMetrics`: `Relaxed` counters.
- Allowed dependencies: `foldhash`, `bytes`, `zerocopy`, `smallvec`, and
  `criterion` for benches. Anything else needs a decision from the owner.
- No `unwrap`, `expect` or `Box<dyn Error>` in library paths: return
  `EngineError`.

## Modules: import only from a lower level

| Level | Module | Owns |
|---|---|---|
| 0 | `types`, `error`, `events`, `metrics`, `common/` | IDs, errors, `DeltaEvents`, counters, subject matching, `SubjectTrie` |
| 1 | `command` | the `Command` vocabulary |
| 3 | `inflight/` | credit counters |
| 5 | `catalog/` | streams, consumers, subscriptions, bindings, match tables |
| 6 | `context` | wiring only, no logic |
| 7 | `runtime/` | `execute` (apply a command), `retire` (remove bindings) |
| — | `lib.rs` | public facade, no logic |

## Types

- A newtype for every ID. Enums, not booleans, for behaviour.
- Wire and hot types: `#[repr(C)]`, explicit `_pad`, size asserted at the
  definition. Wire enums use `TryFromBytes`. Never `repr(packed)`.
- One struct, one concept. Parent IDs inline.
- Who reads a subject goes by its bytes: two subjects can have one hash. What
  is counted per subject goes by `subject_hash: u32`. There is no subject ID
  type.

## Invariants

- Subject → consumer matching is computed at subscribe time, never per message.
- Retiring a binding returns its inflight credit. Forgetting it wedges the
  consumer.
- Applying the same ack twice changes nothing.
- Removing a subscription or a consumer visits its own filters and ids: it
  rebuilds nothing. An index drops a key with its last entry.
