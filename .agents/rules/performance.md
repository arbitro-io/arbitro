---
description: Hardware sympathy and zero-copy rules for every crate in arbitro/ — MANDATORY
---

# PERFORMANCE

Measure first. No optimization without a number before and a number after.

## Copies and allocations

1. One copy on the hot path: into the journal. After ingress use
   `Bytes::clone()` or `.slice()`, never `copy_from_slice`.
2. Zero allocations per message. Scratch buffers are pre-allocated and
   `.clear()`ed per batch. No `String`, `Vec::new`, `Box::new`, `collect`,
   `format!`.
3. Wire types are `zerocopy` with `#[repr(C)]`, explicit padding and a size
   assertion. Overlay a header once; do not parse fields you do not read.
   No `transmute`.
4. Subjects stay `&[u8]`. Validate UTF-8 only at ingress.

## Cache

5. Hot shared structs are 64-byte aligned. Fields with different writers never
   share a line.
6. Arrays beat pointer chasing. Inline the parent IDs.

## Containers, by key shape

| Key | Container |
|---|---|
| Dense, bounded (`StreamId`, `ConsumerId`, ...) | `Vec` indexed directly |
| Dense but unbounded, sparse hash, composite | `HashMap` + `foldhash` |
| 8 entries or fewer | linear scan |

`iter().find()` or `binary_search()` on a dense key is a violation. So is the
default SipHash hasher. The hasher here is `foldhash`; do not add another one.

## Work per message

7. Resolve subject → consumers at subscribe time, never per message.
8. One code path: a single message is a batch of 1.
9. No `Instant::now()` and no logging per message. Timestamps come from the
   caller; observability is `Relaxed` counters.
10. `SeqCst` needs a written reason.
11. Hold the store lock for the append only. Batch socket writes with
    `write_vectored`. Never `fsync` per message inside a shard task.
12. Order match arms by frequency: publish, deliver, ack first.
