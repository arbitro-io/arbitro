# arbitro — the broker

**Rule 0: search before you create.** Grep for the concept in the same module,
its siblings, the other crates and `git log -S` before adding anything. If it
exists, use it, extend it, or copy its name and shape. State what you searched.
The ecosystem rules in `../AGENTS.md` apply here and come first.

Rules below are inviolable. Read the file that covers what you are touching.

| Before you... | Read |
|---|---|
| move code, cross a crate boundary, add an operation | `.agents/rules/arch-boundaries.md` |
| touch a shard task, channel, Gate, shutdown | `.agents/rules/concurrency.md` |
| call `ArbitroEngine` or add a `Command` | `.agents/rules/engine-contract.md` |
| change publish / deliver / ack | `.agents/rules/performance.md` |
| change delivery semantics, limits, identity | `.agents/rules/features-invariants.md` |
| run any test or bench | `.agents/rules/testing.md` |
| edit `crates/arbitro-engine` | `crates/arbitro-engine/.agent/rules/engine.md` |

A rule that names a symbol which no longer exists is a bug in the rule: fix it
in the same change.
