# Performance: what was measured

What made the broker faster, what was tried and left out, and what nobody has
measured yet. The rules are in `.agents/rules/performance.md`, the numbers of the
current version in [`docs/BENCHMARKS.md`](./docs/BENCHMARKS.md). What this page
replaces is in the history: `git show 1523dbe:OPTIMIZATION.md`, and
`docs/IMPROVEMENT_PLAN.md` next to it.

Nothing goes in without a measurement of both sides: release builds, the broker in
a process of its own, on ext4, the sides taking turns, and the median. WSL and the
loopback are not a network. The difference counts, not the number.

## Taken

| Change | Before | After |
|---|---|---|
| Frames queued on a connection leave in one write, in broker and client | 1.23M msg/s, single publishes, 1 connection | 3.24M |
| A reply goes to its session, not through the list of all of them | 3.76M msg/s, single publishes, 4 connections | 8.40M |
| Nobody waits for the answer to an ack that gets none, and a shard takes all commands that are queued | 0.94M acks/s in batches | 4.47M |
| A full segment goes to the disk on a thread of its own | Its shard stood still for 49 ms | It goes on |
| And a full segment does not wait for the one before it | 640 MB from each of 4 clients: 5.3 s, the longest wait 202 ms | 3.2 s, 39 ms |
| Every connection keeps a buffer for answers and one for messages with an id, and short lists lie in their command | 1 to 4 allocations for each message | 0.02 |
| With `fsync = every`, a batch is synced once | 770 msg/s, batches of 256 | 33,000 |
| A start makes one snapshot, not one for each stream | 2,181 ms, 4,000 streams | 81 ms |
| A purge reads what belongs to its stream, not the shard | 10.8 s, 5,000 messages | 1.3 ms |
| The image has glibc, not musl | 4.4M msg/s, single publishes, 4 connections | 7.4M |
| A full ack store forgets the oldest without a search | 308 µs for each ack, 1,000,000 kept | 0.25 µs |
| The crc32 of a record under 128 bytes is taken with zeros in front, and the pages of the journal are asked for 64 at a time | 162 ns for each append of 64 bytes, 2.08 µs for one of 4 KB | 93 ns, 1.65 µs |
| A subscription leaves the match table by its own filters; the pattern tree is not built again | A connection with 5,000 patterns dies: 35.4 s in the engine | 2.0 ms |
| The copy for the drain gets the indices of the bindings in one pass | 51.9 ms after each subscribe, 5,000 literals | 0.7 ms |
| Deleting a stream asks who is on it, not everybody | 6.5 ms, 1,000 subscriptions | 0.24 ms |
| What a new subject resolves to is sorted, not compared one by one | 2.7 ms when 5,000 patterns match | 0.015 ms |
| A shard opens a batch of subscriptions in one go, with one copy for the drain | 2.2 s for 5,000 in frames of 500, without the client library | 0.29 s |
| And each finds its place by its filter, not by looking at all of the consumer's | 0.29 s, and the others waited up to 50 ms for the shard | 14 ms, 2 ms |
| A client keeps the subscriptions of a consumer in one list, and a new one does not move the others | 5,000 opened in batches of 500: Rust 1.5 s, Go 0.47 s, TypeScript 0.31 s | 0.03, 0.06, 0.10 s |
| After a reconnect a client asks for its subscriptions in batches | 5,000 are back after 2.2 s in Rust, 2.3 s in Go, 2.7 s in TypeScript | 0.03, 0.02, 0.04 s |
| What the drain wants to know of all the subscriptions of a consumer it asks once, and one that finds the window used up reads nothing | A backlog of 200,000 for one consumer: 0.18M msg/s with 1,000 subscriptions, 0.03M with 5,000 | 2.4 to 2.9M, 0.27 to 0.31M |
| | The same with acks and a window of 1,000: 0.15M, 0.04 to 0.07M | 0.6 to 0.7M, 0.27M |
| An `Unsubscribe` takes along those of its shard that arrived with it, with one copy for the drain | 5,000 closed one by one: 1.9 s, two cores busy, and the others waited up to 79 ms for the shard | 11 ms, 8 ms |

## Tried and left out

| Idea | Why |
|---|---|
| mimalloc | With glibc no difference, and 283 MB after the load where glibc has 152 |
| Every dependency at its newest, tokio 1.55 included | The same numbers as with only the fixes |
| Joining writes in the client only | 0.42M msg/s, where 1.23M was: the broker still answered one by one |
| A ring between the connections and a shard | One more hop: about 80 ns, for a lock that takes 30 when it is free |
| Mirrors of the engine's counters | They save less than a nanosecond (the bench is `crates/arbitro-engine/benches/catalog.rs`) |
| Storing a message with a `msg_id` without the copy that puts the id in front | The copy takes 4 ns with 64 B and 46 ns with 4 KB, 3 to 4% of storing it. Without it, every message would have to carry its parts |
| A segment full of zeros before it is used, or a sync of only what is new, with `fsync = every` | 1.1 ms for each sync in all cases: it is the disk |

## Rejected without a measurement

| Technique | Why not here |
|---|---|
| `sendfile`, `splice` | What is sent is not what is stored: each receiver has a header of its own. TLS rules it out |
| `MSG_ZEROCOPY` | The kernel documents a gain above 10 KB for each write |
| io_uring | Another runtime |
| Spinning before parking | An idle broker takes no CPU. Batches save the wakeups as well |
| Waiting a moment for more to send | It costs latency when there is little to do. What is queued already makes the batch |
| Bloom filters for message ids | A duplicate has to be certain, and an id that is not there costs one lookup |
| SIMD for subjects | Who gets a subject is looked up once for each snapshot |

## Open

| What | What is known |
|---|---|
| Every change of the catalog copies the match tables of its shard | A subscribe takes 0.5 ms with 900 streams, 0.7 ms with 1,000 subscriptions on one. It is not on the way of a message, and many opened or closed at once make one copy. A client that waits for each answer pays for each |
| A backlog for one consumer with many subscriptions | 5M msg/s with one, 0.3M to 0.7M with 5,000. The drain on its own takes 0.17 µs for each message. Part of the rest is that every batch of subscriptions starts at the beginning of the backlog: 0.65M when they are opened 1,000 at a time, 0.33M with 250 at a time |
| `fsync = every` with single publishes | Each waits for a sync of its own, about 1.3 ms. Those of several connections could share one |
| A page of the journal the first time it is written | About 1.5 µs of the kernel's for each 4 KB: most of the 1.65 µs that a message of 4 KB takes. Pages made ready by another thread would be written to the disk twice; `write` instead of a mapping was not tried |
| The lists of a store grow by doubling | One append in two million takes about 10 ms |
| What the client does for each message it receives | About 25 atomic operations, counted in the code and not measured |
| Where the broker spends its time | `perf` does not run on the machine all this was measured on |
