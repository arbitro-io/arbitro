# Benchmarks

Measured on 2026-12-23: i9-12900K, 24 threads, WSL2, all on one machine over the
loopback. The broker is a release build in a process of its own, keeps its data
on ext4 and has the default `ARBITRO_FSYNC_POLICY=none`. Payloads have 64 bytes.
Each number is the median of three runs, with the lowest and the highest. The
machine was doing other work as well.

A bare TCP echo takes 190 µs here, there and back. That is most of every round
trip below, and on a server with Linux of its own it is much less.

## Publish, Rust client

Millions of messages per second, all connections together, each with a stream of
its own. The clock stops when the broker has confirmed the last message.

| Connections | One frame per message | Batches of 256 | Batches of 256, each confirmed before the next |
|---|---|---|---|
| 1 | 1.69 (1.64–1.89) | 2.79 (2.15–2.94) | 0.71 (0.54–0.74) |
| 2 | 3.04 (2.73–3.27) | 4.81 (4.77–5.14) | 1.32 (1.25–1.39) |
| 4 | 4.23 (4.22–4.43) | 8.66 (7.93–9.06) | 2.34 (2.31–2.49) |
| 8 | 5.75 (5.71–6.04) | 9.59 (9.38–9.90) | 3.61 (2.86–3.72) |
| 16 | 6.17 (4.59–6.40) | 12.32 (11.66–12.59) | 6.64 (5.33–6.92) |

## Deliver and ack, Rust client

| What | Messages per second |
|---|---|
| Reading 300,000 stored messages, one consumer | 3.18M (3.13–3.55) |
| Receive and ack each, at most 256 in flight | 0.65M (0.62–0.66) |
| Receive and ack each, at most 65,535 in flight | 3.60M (3.10–3.73) |
| The same with 4 clients | 4.14M (4.12–4.14) |

For the acks the broker runs inside the bench.

## Other clients, one connection

| Client | What | Result |
|---|---|---|
| Go | `PublishFireAndForget`, one frame per message | 1.73M msg/s |
| Go | `Publish`, confirmed | 244–309 µs each |
| C | `arbitro_publish` | 1.78M msg/s (1.39–2.03) |
| C | Publish, deliver and ack, one after the other | 208 µs at the median, 370 at the 99th percentile |

TypeScript was not measured: node ran on Windows, behind the relay of WSL.

## Again

```bash
cargo build --release -p arbitro-server
ARBITRO_DATA_DIR=/var/tmp/arbitro ./target/release/arbitro-server &
ARBITRO_ADDR=127.0.0.1:9898 BENCH_MODE=publish BENCH_MSGS=400000 \
    cargo bench -p arbitro-e2e --bench throughput
cargo bench -p arbitro-e2e --bench ack
```

Without `ARBITRO_ADDR` the bench starts a broker in its own process. The two
then share their threads, and the numbers say less.
