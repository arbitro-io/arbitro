# Improvement plan: dependencies and performance

Date: 2026-12-12. Branch at writing: `test/audit-red-tests` (`f7c2ce0`).

This plan merges two read-only audits (dependencies, and proven performance techniques) and records what was re-checked before writing it. Nothing in here has been implemented. Every performance gain is a hypothesis until its experiment runs.

Labels used below:

- **Verified**: re-checked against our code, the dependency source in `~/.cargo/registry`, or the upstream changelog or issue.
- **Inferred**: reasoned, not checked.

## 1. Priority summary

| Prio | ID | Item | Really needed? | Benefit | Cost and risk |
|---|---|---|---|---|---|
| P0 | D1 | arc-swap 1.9.1 → 1.9.5 | **Yes** | Removes possible undefined behaviour on the publish and drain paths | Lockfile only; hot path, so bench |
| P0 | D2 | tokio 1.51.0 → 1.51.7 | **Yes** | Drops a scheduler change upstream reverted for its performance cost, plus mpsc and runtime fixes | Lockfile only, same minor |
| P0 | D3 | rustls 0.23.47, rustls-webpki 0.103.17, webpki-roots 1.0.12 | **Yes, if TLS is deployed** | Client stops trusting compromised emSign intermediates; handshake fixes | Lockfile only; do not go past 0.23.47 yet (§2) |
| P0 | D4 | serde_json 1.0.149 → 1.0.157 | Not for safety (unreachable) | CI audit job goes green | Lockfile only, cold path |
| P1 | D5 | Dual crypto provider in TLS builds | **Unproven**: test first | If real, TLS builds panic at first handshake | One test; fix is a manifest line |
| P1 | D6 | CI never builds `tls`; `deny.toml` only fits the no-TLS graph | Yes | TLS regressions and advisories become visible | CI and `deny.toml` only |
| P1 | D7 | rustls-pemfile is unmaintained | Yes, not urgent | Removes an archived crate | 4 call sites, startup path |
| P2 | E1–E9 | Performance experiments (§4) | Each one decides itself | See each experiment | Separate worktree per experiment |
| P3 | D8–D12 | Planned upgrades (§5) | Later | Hygiene and future speed-ups | API or behaviour changes |

## 2. P0 — security and soundness (lockfile only)

### D1. arc-swap 1.9.1 → 1.9.5

- **Problem (Verified).** On versions up to 1.9.4, `load()` on one `ArcSwap` can return a value stored in a different instance when a freed address is reused. With different pointee types this is type confusion; the reporter reproduced a SIGSEGV.
  - Upstream issue: vorner/arc-swap#210, reproduced on 1.9.1 and 1.9.2.
  - Fixed only in 1.9.5. The 1.9.3 `rwlock-strategy` feature was only a workaround.
- **Why it applies to us (Verified).** Two `ArcSwap` families with different types live in one process and are written while read:
  - `NameRegistry.hot: ArcSwap<HotSnapshot>` (`arbitro-common/src/name_registry.rs:83`), read on every publish;
  - `SnapshotSwap<DrainSnapshot>` (`arbitro-server/src/shard/shared.rs:366`), read on every drain cycle.
- **Benefit.** Removes undefined behaviour on the hottest paths. The probability per operation is very low, but the outcome is a crash or a wrong routing decision, not an error.
- **Cost.** No API change. Upstream publishes no performance number for the fix, so run the publish and fanout benches before and after.

### D2. tokio 1.51.0 → 1.51.7

- **Problem (Verified, tokio CHANGELOG).**
  - 1.51.0 shipped "steal tasks from the LIFO slot" (#7431). 1.51.2 reverted it "due to its performance impact" (#8065). We are locked on exactly the release that carries it.
  - 1.51.3–1.51.7 also fix:
    - 1.51.3: mpsc `len()` underflow, `OwnedPermit::release()` not notifying, and `try_recv()` returning the wrong result on a closed channel;
    - 1.51.4: the driver skipped when `before_park` schedules work;
    - 1.51.5: mpsc index wraparound and timer-lock ordering;
    - 1.51.7: waker panic-safety.
  - The RUSTSEC-2026-0386 advisory (`AsyncFd`) does not reach us: there is no `AsyncFd` in our code.
- **Benefit.**
  - Removes a known scheduler regression from every broker number measured on this lock.
  - Fixes mpsc bugs in a broker built on tokio mpsc.
- **Cost.** Same minor version, bug fixes only. Run the bench anyway, because the LIFO revert changes scheduling. 1.54.2 is a separate experiment (E9).
- **Also refresh the lockfiles of `arbitro-kit` (1.52.1) and `arbitro-raft` (1.50.0)** for their own tests.

### D3. rustls stack, only if TLS is deployed

- **Problem (Verified).**
  - RUSTSEC-2026-0382 and -0381: the client trusts `webpki_roots::TLS_SERVER_ROOTS` (`arbitro-client-tokio/src/conn/session.rs:43`), which still contains emSign intermediates whose private keys are public.
  - RUSTSEC-2026-0285: handshake messages accepted at the wrong encryption level. Low impact.
- **Benefit.** A TLS client cannot be fooled by a certificate chained through those intermediates.
- **Cost.** Stop at rustls **0.23.47**. 0.23.48 and 0.23.49 deprecate `ring::default_provider()` and `ClientConfig::builder()`/`ServerConfig::builder()`, which we use. CI builds with `-D warnings`, so those deprecations would break any TLS build. Moving past 0.23.47 is D9.

### D4. serde_json 1.0.149 → 1.0.157

- **Problem (Verified).** RUSTSEC-2026-0649, -0650 and -0659 are all unreachable here: the `raw_value` feature is off, there are no bool-keyed maps, and JSON is only parsed on cold frames.
- **Benefit.** None for safety. It turns the CI `cargo deny` advisories check green, except for chrono (D8).
- **Cost.** Patch-level, cold path.

## 3. P1 — verify, then fix

### D5. Two TLS crypto providers in one build (Inferred, must be proven)

- **Claim.**
  - `tokio-rustls` is declared with default features in `arbitro-server/Cargo.toml:60` and `arbitro-client-tokio/Cargo.toml:31` (Verified), which enables rustls `aws_lc_rs`.
  - The client also enables `ring` (Verified, `Cargo.toml:32`).
  - rustls only picks an implicit provider when exactly one is enabled, and we never call `install_default` (Verified by grep).
  - So `builder()` should panic in a build where both are on. **Not yet observed.**
- **Verify first.** One e2e test, built with client `tls` and server `tls` together, that completes a TLS handshake and one publish. If it panics, the claim holds.
- **Fix if red.** Set `default-features = false, features = ["ring", "tls12", "logging"]` on `tokio-rustls` in both crates. This also drops aws-lc-rs, its C build, and several duplicate crates.
- **Benefit.** TLS builds work at all, which today nothing checks (see D6).

### D6. CI and deny.toml do not cover TLS (Verified)

- `ci.yml` only builds `--features cluster`.
- `deny.toml` fails with `--all-features`:
  - licenses: ISC, BSD-3-Clause and CDLA-Permissive-2.0 are not allowed;
  - bans: getrandom ×3, r-efi ×2, windows-sys ×2;
  - the `ring` license clarification is stale (ring 0.17 declares its own license).
- **Fix.** Add a `tls` and `cluster-tls` build to CI, and add `cargo deny --all-features`. Allow the three licenses, remove the stale clarification, and add `skip` entries for the duplicates that remain after D5.
- **Benefit.** D3, D5 and D7 stay fixed.

### D7. Replace rustls-pemfile (RUSTSEC-2025-0134, unmaintained)

- 4 call sites: `transport/tls.rs:48,52` and `cluster/security.rs:199,206`.
- Replace them with `rustls_pki_types::pem::PemObject`, which is already in the graph.
- Startup path only.

## 4. P2 — performance experiments

All performance work runs as **separate experiments**, each one in its own `git worktree`, never mixed with fixes. An experiment ends in one of two ways:

- **kept**: it met its decision number, and becomes a normal change with tests;
- **killed**: it missed. The worktree is deleted and the result recorded below.

### 4.1 Environment: as close to production as we can get

| Aspect | Rule | Why |
|---|---|---|
| OS | WSL Linux, never Windows | Windows numbers for async I/O are not valid (project rule) |
| Build | `--release`, the same `Cargo.lock` on both sides except the item under test | Only the variable under test changes |
| Broker | The real binary as a separate process, configured through env vars as in the Docker image (cluster off) | In-process test helpers share a runtime with the client and hide wakeup costs |
| Store | Default `FsyncPolicy::None` and the tolerant store, on the WSL ext4 disk, not tmpfs | Matches the default deployment (`config.rs:144-150`) |
| Network | TCP over loopback. Note in every report that this understates network cost | Same TCP stack and syscalls as production |
| Volume | At most 1000 messages per run without explicit approval; timeout, smoke run first, `tee` to a log, one bench at a time, never in the background | Project bench rules |
| Comparison | Baseline (A) and candidate (B) on the same commit, alternated A B A B A B, report the median and the spread | Removes drift between runs |
| Benches | Real round trips. Label fire-and-forget, pipelined, wait and batch-wait honestly | Project bench-honesty rule |

**Known limit.** WSL plus loopback is not a real network or a bare-metal server. Absolute numbers do not transfer. Only the A/B difference is the result.

### 4.2 Experiments, cheapest first

The first four need **no code change**. They decide whether the code-changing candidates are worth starting.

#### E1. Writes per message (decides C1 and C5)

- **Hypothesis (code Verified).**
  - The broker writer does one `write_all` per frame (`transport/registry.rs:535-553`), so every 24-byte RepOk is one syscall.
  - The client writer drains queued frames with `try_recv`, but still does one `write_all` each on an unbuffered write half (`arbitro-client-tokio/src/transport/writer.rs:76-81`, `conn/session.rs:277`).
  - On loopback a `write` costs about as much as the whole measured RepOk cost (~560 ns, 62% of a publish).
- **Measure.** `strace -c -f -e trace=write,writev,sendto` on the broker, then on the bench process, during `publish_throughput.rs` `publish_single`. Compute writes per message.
- **Decision.**
  - If writes per message are already under 0.2, kill C1 and C5.
  - Otherwise prototype C1 (take everything queued; copy small frames into one buffer; use `write_vectored` for large frames).
  - Keep it only with at least 15% more `publish_single` throughput and no regression in `publish_single_sync`.
- **Benefit if kept.** The largest single cost of fire-and-forget publish. It does nothing for strictly synchronous publish.
- **Result: C1 kept, on both sides.** `publish_single` with 1 connection 1.24M → 3.2M msg/s.

#### E2. Wakeups per ack (decides C3)

- **Hypothesis (code Verified).** Two things cost wakeups on every ack:
  - **The ack frame:** `v2_ack` and `v2_batch_ack` await a reply and discard it (`dispatch_v2.rs:961-971`, `:998`). The read loop parks until the command worker answers, which means two cross-task wakeups per ack frame.
  - **The command worker:** it takes one command per `select!` pass and builds two new `sleep` futures each pass (`shard/worker.rs:651-676`).
- **Measure.** `perf stat -e sched:sched_wakeup,context-switches` on the broker during `arbitro-e2e/benches/ack.rs`; compute wakeups per ack.
- **Decision.**
  - Under ~0.2 per ack: the Rust client already batches enough, so C3 matters only for clients that do not batch. Record that and stop.
  - Otherwise prototype:
    - **C3a:** send without awaiting the discarded reply;
    - **C3b:** drain the queued commands per wakeup;
    - **C3c:** one pinned `Sleep`, reset only when the deadline changes.
  - Then run `ack.rs` and `max_inflights.rs`.
- **Must check before C3a.** Does any test or client rely on an ack being applied before the next frame is read? Unknown today.
- **Benefit if kept.** Fewer wakeups per ack, and the read loop stops blocking between ack frames. On WSL a wakeup was measured at ~10 µs.
- **Result: C3a and C3b kept.** `ack.rs`, 200,000 messages, medians, sides alternated. C3a: batches 0.94M → 3.36M acks/s, single +14%, 4 clients +16%. C3b on top: batches → 4.47M, the rest unchanged. A connection has at most 16 frames of acks waiting in the shards, or one client could fill their queues; without that limit C3a alone gives 4.26M. No test relied on the old order.

#### E3. Broker profile at 1 and 16 connections (decides C2 and C10)

- **Hypothesis (code Verified).** Per publish frame, today:
  - `touch` takes the clock `RwLock` and the **global** `sessions` mutex (`registry.rs:379-386`);
  - each RepOk takes the same mutex again (`registry.rs:487-498`) and allocates. `Bytes::copy_from_slice` is `data.to_vec().into()` in bytes 1.11.1, Verified in the source.
  - The F34 comment at `registry.rs:471-474` claims the copy is inline and heap-free. **That comment is wrong**, and it gets fixed whatever this experiment decides.
- **Measure.** `perf record -g` on the broker under `publish_single` at 1 and 16 connections. Add up `touch`, `enqueue`, mutex slow paths, `malloc` and `free`.
- **Decision.**
  - Under 5% of broker CPU: kill C2.
  - Otherwise prototype:
    - **C2a:** the read loop holds the session's `write_tx` and `last_activity` itself;
    - **C2b:** one reply buffer per socket read.
  - Keep it with at least 10% at 1 connection or a clearly better 16-connection curve.
  - C10 (rehashing the subject in the drain, the double match-table probe, three `ArcSwap` loads per publish) is done only if this profile shows each above 3%.
- **Benefit if kept.** Removes the only lock shared by all connections on the publish path, plus one allocation per publish.
- **Result: C2a kept.** Replies go straight to the session. `publish_single` with 4 connections 3.76M → 8.4M msg/s. C2b and C10 were not tried: `perf` does not run on this machine.

#### E4. Allocator swap (decides C7; a "maybe")

- **Hypothesis (Inferred).** Several hot allocations are freed on another thread:
  - the RepOk `Bytes`;
  - delivery frames;
  - `Vec<DeliveredEntry>`;
  - `Vec<AckEntry>`.

  glibc malloc handles this pattern poorly. mimalloc and jemalloc are built for it.
- **Measure.** No code: start the broker with `LD_PRELOAD` of mimalloc, then of jemalloc. Run `publish_throughput.rs`, `fanout.rs` and `memory_growth.rs`, three times each.
- **Decision.** At least 5% throughput, or a clear RSS gain (relevant to the open fanout RSS regression), reproduced three times. Otherwise kill.
- **Benefit if kept.** Possibly a small gain everywhere, for one line (`#[global_allocator]`).

#### E5. CRC on small records (decides C8 and the crc32fast bump; a "maybe")

- **Fact (Verified in source).** crc32fast 1.5.0 falls back to its table implementation under 128 bytes (`specialized/pclmulqdq.rs:82`). A small message's record never reaches the SIMD path. The CRC runs inside the store lock (`arbitro-store/src/tolerant.rs:481`).
- **Measure.** Criterion micro-bench at 48, 96, 160, 512 and 4096 bytes, comparing:
  - crc32fast 1.5.0;
  - crc32fast 1.5.6 (its changelog says "speed up small inputs");
  - the `crc32c` crate (hardware instruction).
- **Decision.**
  - crc32fast 1.5.6 bump: keep it if it is faster at 96 bytes. Lockfile only, same on-disk format.
  - CRC32C: only if it saves at least 30 ns at 96 bytes **beyond** what 1.5.6 gives. CRC32C is an on-disk format change (version marker, read path for old segments). It must not start without that number.
- **Benefit if kept.** A shorter store critical section on every disk-backed append.

#### E6. Bitset window for delivery suppression (decides C6; a "maybe")

- **Hypothesis (code Verified).** In ack mode, every delivered message:
  - inserts into a `BTreeSet` (`drain.rs:721`);
  - is probed per (entry, recipient) (`drain.rs:1002`);
  - and every floor raise calls `BTreeSet::split_off`, which allocates (`shard/consumer_subjects.rs:108-116`).

  The window is bounded (`SUPPRESS_CAP = 4096`), so a 512-byte ring of `u64` words can replace it. An allocation per floor raise was measured earlier at ~47 ns per message.
- **Measure.** Micro-bench next to `arbitro-common/benches/consumer_cursor.rs`: 256 × suppress, raise the floor, then 256 × check, on both structures. Then `ack.rs`.
- **Decision.** At least 5× in the micro-bench **and** at least 5% less broker CPU per acked message. Otherwise the `BTreeSet` stays.
- **Must preserve.** "Evict the lowest when full" becomes "advance the window base". Same conservative direction; this needs its own test.

#### E7. Client receive path (decides C4)

- **Hypothesis (Inferred count).** Each received message pays about 25 atomic operations:
  - a `RwLock` read and a map lookup;
  - a `Sender` clone;
  - two more `Sender` clones held inside `Message`;
  - `Arc` and `Bytes` clones.

  That is consistent with the measured 711 ns per message on the client, against 143 ns on the server.
- **Measure.** A new criterion bench of `dispatch_batch_deliver` on a 256-entry frame. Then `fanout.rs`.
- **Decision.** At least 25% fewer ns per message. Batch hand-off to the user (C4c) changes the public API, so it would need the coordinated change across all four clients (AGENTS.md rule 4). Only C4a and C4b are internal.

#### E8. Hot-path dependency bumps (bytes 1.12.2, zerocopy 0.8.66)

- **Changelog (Verified by the dependency audit).**
  - bytes 1.12.2 inlines `BytesMut::put_slice` and adds `put_u8` fast paths. Every frame encoder uses them.
  - zerocopy optimises bounds checking and inlines layout helpers.
  - Neither breaks the API.
- **Measure.** `publish_throughput.rs`, `fanout.rs` and `ack.rs`, A/B.
- **Decision.** Keep them if nothing regresses. These are maintenance bumps; a gain is a bonus, not the reason.

#### E9. tokio 1.54.2 (after D2)

- **Changelog (Verified).**
  - cache-padded injection queue and idle state, with the injection queue on its own mutex;
  - `Notify` uses acquire/release orderings;
  - accepted sockets start readable and writable, which saves a readiness round trip.
- **Measure.** The same three benches against the D2 baseline (1.51.7).
- **Decision.** Keep it only if it is no worse anywhere and better somewhere.

### 4.3 Order

E1, E2, E3 and E4 first. They cost no code, and their results decide whether C1, C3, C2 and C7 are worth writing. Then E5 and E6, the micro-bench "maybes". Then E7, E8 and E9.

### 4.4 Rejected, with reasons

| Technique | Why not here |
|---|---|
| `sendfile`/`splice` from the mmap | The wire entry is not the stored bytes: it has a per-recipient header, a `reply_to` extracted from the payload and a stripped payload. TLS rules it out completely. |
| `MSG_ZEROCOPY` | The kernel documents a gain only above ~10 KB per write. Loopback copies anyway, so local benches would mislead. |
| io_uring | A different runtime model; it belongs to the v2.0 share-nothing work. |
| Spin-then-park | Breaks the no-spin rule and the ~0% idle CPU goal. Remove wakeups by batching instead. |
| Timed linger (Kafka `linger.ms`) | Adds latency at low load. Batch-until-idle (C1) gets the same batches with no timer. |
| Cache-line padding | No evidence of false sharing. Would need `perf c2c` first. |
| Swiss tables, perfect hashing | std `HashMap` is already a Swiss table. The small sets are already linear scans, and action dispatch is a jump table. |
| Interpolation search, Elias-Fano | The seq index is O(1) by subtraction, and the seqs are dense. |
| Bloom or cuckoo filters for dedup | Dedup must be exact, and negative lookups are already one probe. |
| Roaring bitmaps | The window is bounded and dense; a plain ring (E6) is enough. |
| SIMD subject matching | Pattern resolution is cached per subject per snapshot, so it is not on the steady-state path. |
| Another timing wheel | The hierarchical wheel is already O(1). |

## 5. P3 — planned, not now

| ID | Item | Why later |
|---|---|---|
| D8 | croner 2.2 → 5 with jiff; drop chrono (RUSTSEC-2026-0543, unmaintained) | API break in `cron.rs`, and croner 5 rejects some patterns 2.x accepted. Needs a migration test over stored cron definitions. Brings DST fixes. |
| D9 | rustls 0.23.49 with `builder_with_provider` | Code change at 3–4 call sites. Pairs naturally with D5. |
| D10 | Toolchain 1.92 → current, then parking_lot 0.13 | parking_lot 0.13 needs Rust 1.95 and removes eventual fairness, which changes how the drain and command tasks share the store lock. Needs a starvation test. |
| D11 | foldhash 0.1 → 0.2 | Six crates must move together (~90 sites). Upstream does not promise stable hash output; check that no hash value is persisted or sent on the wire first. |
| D12 | Dev hygiene | Drop `tokio-uring` (unmaintained, not used in `src/`, the cause of several duplicates). Bump or drop `flume` (its `spin` dependency is yanked). Unify criterion (engine pins 0.5). Refresh the raft lock (crossbeam-epoch advisory, dev only). |

## 6. Open questions

- Does production enable TLS? This decides how urgent D3 and D5 are.
- Does anything depend on an ack being applied before the next frame on the same connection is read? This blocks C3a.
- Is `ARBITRO_FSYNC_POLICY=every` used anywhere? If not, C9 (sync only the dirty range, group commit) is dropped.

## Sources

- arc-swap CHANGELOG and issue #210: https://github.com/vorner/arc-swap
- tokio CHANGELOG: https://github.com/tokio-rs/tokio/blob/master/tokio/CHANGELOG.md
- RustSec advisories: https://rustsec.org/advisories/
- Smart batching (Thompson, 2011): https://mechanical-sympathy.blogspot.com/2011/10/smart-batching.html
- MSG_ZEROCOPY: https://www.kernel.org/doc/html/latest/networking/msg_zerocopy.html
- Tokio scheduler: https://tokio.rs/blog/2019-10-scheduler
- The full audit reports (dependency table, per-candidate detail) were working files of this session and are not part of the repository.
