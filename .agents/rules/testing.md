---
trigger: always_on
description: Mandatory rules for compiling and running tests and benchmarks
---

# BUILD, TEST, BENCH

Everything runs in WSL. Source may stay under `/mnt/`; benches may not run there
(the 9P mount distorts TCP, disk and latency numbers).

## Test

```bash
wsl.exe -d Ubuntu -- bash -lc 'cd /mnt/d/.../arbitro && cargo test -p <crate> <test_name>'
```

- After a fix: the one failing test first. The full workspace suite at the end.
- Tests run in parallel, on 4 CPUs too: that is what CI has. Try a new one with
  `taskset -c 0-3`. A port and a data directory of its own, no fixed waits.
- `timeout` kills cargo, not the broker that a test started. Before blaming a
  race, look for leftovers: `ps -eo pid,etime,args | grep target/`.

## Bench

```bash
# 1. compile in place
wsl.exe -d Ubuntu -- bash -lc 'cd /mnt/d/.../arbitro && cargo bench --bench <name> --no-run'
# 2. copy the binary, run it from native storage
wsl.exe -d Ubuntu -- bash -lc 'mkdir -p /tmp/arbitro && cp -a <binary> /tmp/arbitro/ && cd /tmp/arbitro && timeout 120 ./<binary> --bench 2>&1 | tee /tmp/bench.log'
```

- One bench at a time, in the foreground, smoke run under 1000 messages first.
- `cp -a` for the binary only. Never `rsync`, never a copy of the source tree.
- Never with `--features lifecycle_trace`: it takes a global lock at every hot
  call site and costs about half the throughput.
- Real client against a real broker. Label fire-and-forget and confirmed
  publish separately.
- Benches live in `benches/`, examples in `examples/`.
