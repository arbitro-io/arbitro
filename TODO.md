# Open work

What the broker and its Rust client do not do yet. Measured limits and what was
tried for speed are in [`OPTIMIZATION.md`](./OPTIMIZATION.md).

The audit of 2026-07 had 117 items. All are closed but the ones below. Their
text is in the history: `git show c926925:TODO.md`.

## Missing features

| Item | Today | What it takes |
|------|-------|---------------|
| Dead letters in the broker | Past `max_nack` a message is delivered again, with a warning in the log. A service of the client handles a request that fails again every 250 ms, for up to an hour, and who asked gets a timeout. Only workflows have dead letters | A stream to send them to, named by the consumer: a field on the wire, so all clients |
| `RetentionPolicy::Interest` | Accepted, with a warning in the log. The stream keeps its messages as with `Limits` | To know, for each message, whether every consumer whose filter admits it has finished it |
| Replicated messages | A cluster agrees on streams and consumers. Each message stays on the node that took it | Log shipping per stream, and one leader per stream |
| FEAT-13: client certificates | `TlsConfig::root_ca_pem` trusts a private CA. The client cannot show a certificate of its own | A certificate and a key in `TlsConfig`, and a CA for clients in the broker |
| FEAT-14: several addresses | `ClientConfig::addr` is one address | A list, and the next one at each attempt to reconnect |
| `max_subject_inflight` over several streams | Each shard counts for itself | A count that shards share, or one shard per subject |

## Known limits

- Message ids are remembered for the window, but not those of messages that were
  already deleted when the broker restarted.
- A delayed message can be delivered twice if the broker dies between storing it
  and marking it as done.
- Two subscriptions of one fanout consumer with the same filter save one
  position. After a restart one of them can miss or repeat what only the other
  had been given.
- With `fsync = every`, each single publish waits for a sync of its own. Batches
  share one.

## Upkeep

- CI-4: `fuzz_random_bytes` sends random bytes to a running broker. There is no
  `cargo-fuzz` target for the parsers of `arbitro-proto`.
- parking_lot 0.13 needs Rust 1.95 and changes how a lock is handed over. Test
  first that the drain is not starved by publishers.
- foldhash 0.2 may give other hashes than 0.1. Stream ids on the wire and on the
  disk are such hashes.
- rustls after 0.23.47 deprecates `ring::default_provider()`.

## Only with a new version of the protocol

- CQ-4: names and subjects in the JSON of the cold path are arrays of numbers.
- CQ-5: two header formats of 16 bytes, told apart by the action code.
