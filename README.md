# Arbitro

> [!WARNING]
> **Project Status: In Development**. Arbitro is currently in active development. APIs and wire protocols are subject to change. Not yet recommended for production use without prior testing.

**Arbitro** is a Stateful Flow Broker designed for high concurrency and low-latency message delivery. It is not just a message pipe; it is a reactive engine that uses KV state to control message flow efficiently.

## Star Feature: `MaxSubjectInflight`

Arbitro's unique power is not "streams + consumers" -- that is table stakes. It is **per-subject, per-consumer flow control** with wildcard patterns, resolved at delivery time with O(1) atomics on the hot path.

```rust
let consumer_cfg = ConsumerConfig::new(b"gateway", b"ORDERS")
    .filter(b"orders.>")
    .ack_policy(AckPolicy::Explicit)
    .max_inflight(10000)
    .max_subject_inflight(b"orders.premium.>", 30)   // 30 per unique premium.*
    .max_subject_inflight(b"orders.basic.>", 10)     // 10 per unique basic.*
    .max_subject_inflight(b"orders.freemium.>", 1)   // 1 per unique freemium.*
    .build();
```

One rule isolates an unbounded number of subjects. A saturated `orders.freemium.u_12345` does **not** impact `orders.freemium.u_12346` -- each unique subject is an independent credit pool.

## Key Features

- **Massive Subject Partitioning** -- millions of unique subjects, one rule.
- **High Throughput** -- optimized hot path, no GC pauses.
- **Crash-Safe Persistence** -- Magic Byte (0xAF) validation survives `SIGKILL`.
- **Reactive Model** -- callback + pull subscription modes.
- **Parallel Architecture** -- publish never blocks on delivery.
- **Ack Timeout & Nack Delay** -- per-consumer timing wheel auto-nacks stale deliveries and supports delayed requeue.
- **Message Headers** -- zero-copy TLV key-value metadata attached to messages, transparent to consumers.

## Quick Start

### Install from source

```bash
# Direct install of the broker binary from this repo
cargo install --git https://github.com/zenozaga/arbitro-io arbitro-server

# Or for the in-process client lib (add to your own Cargo.toml):
#   arbitro-client-tokio = { git = "https://github.com/zenozaga/arbitro-io" }
```

### Docker

```bash
docker compose up -d   # default port: 9898
```

## Environment

An empty variable is not set. One that cannot be understood stops the start:
the broker says which one, and does not go on without it.

| Variable | Default | Description |
|----------|---------|-------------|
| `ARBITRO_LISTEN` | `0.0.0.0:9898` | TCP listen address |
| `ARBITRO_MAX_CONNECTIONS` | `10000` | Max concurrent TCP connections |
| `ARBITRO_WRITE_BUFFER_CAP` | `8192` | Write channel capacity per connection |
| `ARBITRO_DRAIN_STALL_EVICT_MS` | `5000` | Give up on a connection that has not read a delivery for this long: its subscriptions end, and what it had in flight goes to the rest of its group or waits for it. `0` disables. |
| `ARBITRO_IDLE_TIMEOUT` | `300` | Idle timeout (s) |
| `ARBITRO_KEEPALIVE_INTERVAL` | `30` | Keepalive ping interval (s) |
| `ARBITRO_METRICS_INTERVAL` | `5` | Periodic metrics log interval (s). `0` disables. |
| `ARBITRO_AUTH_TOKEN` | _unset_ | If set, every connection must send `Auth` (shared bearer token) before any other frame. |
| `ARBITRO_DATA_DIR` | `./data` | Directory for the message journal and the command log. |
| `ARBITRO_TLS_CERT` | _unset_ | Path to a PEM cert. Enables TLS; `ARBITRO_TLS_KEY` required. |
| `ARBITRO_TLS_KEY` | _unset_ | Path to the matching PEM private key. |
| `ARBITRO_SHARDS` | as the data has, or CPU count | Number of shards. Each is two tasks and a store; a stream lives on one. It is fixed once there is data: the broker refuses to start with another number. |
| `ARBITRO_SHUTDOWN_TIMEOUT` | `10` | Grace period (s) for in-flight writes before force-close on shutdown. |
| `ARBITRO_CHANNEL_CAPACITY` | `4096` | Per-shard command channel capacity. |
| `ARBITRO_MAX_FEED_PER_CYCLE` | `256` | Messages the drain reads before it sends what it has. |
| `ARBITRO_MAX_FRAME_SIZE` | `67108864` | Max frame body bytes (64 MiB). Rejects oversized frames. |
| `ARBITRO_MAX_OPS_PER_SEC` | `0` | Max frames/sec per connection (`0` = unlimited). |
| `ARBITRO_FSYNC_POLICY` | `none` | `none`: writes reach the disk on the store's own schedule and on shutdown, so a power cut may lose the last ones. `every`: nothing is confirmed before it is on disk. |
| `ARBITRO_MAX_STREAMS_PER_CONN` | `1000` | Streams one connection may create (`0` = unlimited). |
| `ARBITRO_MAX_CONSUMERS_PER_CONN` | `1000` | Consumers one connection may create (`0` = unlimited). |
| `ARBITRO_MAX_CRONS_PER_CONN` | `1000` | Crons one connection may create (`0` = unlimited). |
| `ARBITRO_MAX_SUBSCRIPTIONS_PER_CONN` | `10000` | Subscriptions one connection may hold (`0` = unlimited). |
| `ARBITRO_AUTH_USERS` | _unset_ | Users with permissions: `user1:token1:publish,consume;user2:token2:admin`. `publish` is for publishing, `consume` for consumers, subscriptions, acks and crons, `admin` for everything, streams included. Everybody who got in may look things up. The rest is refused with `PermissionDenied`. |
| `ARBITRO_HEALTH_LISTEN` | _unset_ | HTTP address for `/health` and `/ready`. |
| `ARBITRO_METRICS_LISTEN` | _unset_ | HTTP address for `/metrics`. |
| `ARBITRO_LOG` | `info` | Log filter, in the form of `RUST_LOG`, which counts if this one is not set. |
| `ARBITRO_LOG_FORMAT` | `text` | `text` or `json`. |
| `ARBITRO_CLUSTER_PEERS` | _unset_ | Every node, this one included: `1@ip:port,2@ip:port,3@ip:port`. Enables Raft clustering (requires `cluster` feature). |
| `ARBITRO_CLUSTER_NODE_ID` | `1` | This node's peer ID in the cluster. |
| `ARBITRO_CLUSTER_LISTEN` | `0.0.0.0:9900` | TCP address for Raft inter-node traffic. |

`arbitro-server --help` also lists the limits and the TLS settings of the
traffic between nodes.

## Observability

On startup, the broker logs a single summary line of the recovered state:

```
INFO arbitro_server::server: listening addr=0.0.0.0:9898
INFO arbitro_server::observe::summary: broker state ready streams=4 consumers=12 messages=18302 bytes=4823104
```

Every `ARBITRO_METRICS_INTERVAL` seconds it then emits a metrics line with:

- **Gauges** (current state): `connections`, `streams`, `consumers`, `consumers_paused`,
  `ack_pending` (total in-flight unacked), `max_ack_pending` (worst-loaded consumer),
  `stream_messages`, `stream_bytes`.
- **Deltas this tick**: `published`, `delivered` (redeliveries included), `acked`,
  `nacked`, `drop_conn_write` (frames for a client that does not read).

```
INFO arbitro_server::observe::summary: metrics interval_s=5 connections=2 streams=4
     consumers=12 consumers_paused=0 ack_pending=87 max_ack_pending=43
     stream_messages=18302 stream_bytes=4823104 published=4128 delivered=4115
     acked=4072 nacked=0 drop_conn_write=0
```

Clients can also query a single consumer's pending-ack count over the wire
via the `ConsumerStats` action -- see the Rust/TypeScript clients for
`get_pending(consumer_id)` / `getPending(consumerId)` APIs.

### Operator endpoints + signals

| Surface | Trigger | Output |
|---------|---------|--------|
| `/health` (HTTP) | `ARBITRO_HEALTH_LISTEN=0.0.0.0:9090` | `200` while every shard is alive, else `503`: restart it. |
| `/ready` (HTTP) | the same address | `200` when every shard answers, else `503`: send it no clients for now. |
| `/metrics` (HTTP) | `ARBITRO_METRICS_LISTEN=0.0.0.0:9091` | Prometheus text-format counters + gauges: `arbitro_publish_total`, `arbitro_deliver_total`, `arbitro_ack_total`, `arbitro_ack_not_found_total`, `arbitro_nack_total`, `arbitro_nack_not_found_total`, `arbitro_streams`, `arbitro_consumers`, `arbitro_connections`, `arbitro_ack_pending`, `arbitro_silent_drops_conn_write`. |
| `SIGUSR1` (Unix) | `kill -USR1 <pid>` | Writes `<data dir>/arbitro-dump-<pid>-<ms>.json` with a flat diagnostic snapshot (gauges, counters, silent drops, per-stream messages/bytes). |
| `SIGHUP` (Unix) | `kill -HUP <pid>` | Turns the details of the broker on in the log, and the next one off again. No restart. |
| `arbitroctl` (CLI) | `cargo install --git ... arbitroctl` | `list-streams`, `list-consumers`, `create-stream`, `delete-stream`, `purge-stream`, `drain-subject`, `delete-message`, `consumer-pending`. Talks to `ARBITRO_ADDR` (default `127.0.0.1:9898`). |

## Usage

### Publish

```rust
// Single fire-and-forget
client.publish(stream_id, b"orders.freemium.u1", payload.into()).unwrap();

// Sync publish — waits for broker confirmation (RepOk)
let reply = client.publish_sync(stream_id, b"orders.new", payload.into()).await?;

// Publish with dedup (idempotency)
client.publish_with_id(stream_id, b"orders.new", b"order-abc-123", payload.into()).unwrap();

// High-density batch
client.publish_batch(stream_id, &[
    BatchEntry { subject: b"orders.premium.u1", payload: &payload, msg_id: b"" },
    BatchEntry { subject: b"orders.premium.u2", payload: &payload, msg_id: b"" },
]).unwrap();
```

### Publish with Headers

Attach arbitrary key-value metadata to messages. Headers are stored alongside the payload and delivered transparently -- consumers receive the user payload without header overhead.

```rust
// Publish with custom headers (e.g. tracing, routing metadata)
client.publish_with_headers(
    stream_id,
    b"orders.created",
    &[(b"trace-id", b"abc-123"), (b"source", b"checkout-svc")],
    payload.into(),
).await?;

// Headers with dedup (msg-id is a well-known header key)
client.publish_with_headers(
    stream_id,
    b"orders.created",
    &[(b"msg-id", b"order-abc-123"), (b"priority", b"high")],
    payload.into(),
).await?;
```

```typescript
// TypeScript — headers as an object
await client.publish('orders', 'orders.created', payload, {
  headers: { 'trace-id': 'abc-123', 'source': 'checkout-svc' },
});

// Headers + dedup
await client.publish('orders', 'orders.created', payload, {
  msgId: 'order-abc-123',
  headers: { priority: 'high' },
});
```

```go
// Go — headers via functional option
err := client.Publish(ctx, "orders", "orders.created", payload,
    arbitro.WithHeaders(map[string]string{
        "trace-id": "abc-123",
        "source":   "checkout-svc",
    }),
)
```

Headers use a zero-copy TLV wire format -- no serialization overhead on the broker hot path. The broker persists headers alongside the entry and strips them on delivery so consumers see only the user payload.

### Callback subscription (zero-latency)

```rust
let _handle = consumer.subscribe_callback(Some(b"orders.premium.>"), move |msg| {
    println!("VIP logic fired: {:?}", msg.subject);
    msg.ack();
}).await?;
```

### Worker-paced consumption (pull semantics)

Arbitro does not have a separate `Pull` action on the wire. Pull-style
flow control is an emergent property of the existing primitives:

```rust
// Create the consumer with explicit acks + a bounded inflight cap.
// `max_inflight = N` means the broker will deliver up to N messages,
// then stop until the consumer acks — exactly the "fetch N, process,
// fetch N more" loop you'd expect from a pull API.
let consumer = ConsumerBuilder::new(b"worker")
    .filter(b"orders.basic.>")
    .max_inflight(10)
    .ack_policy(AckPolicy::Explicit)
    .create(&client, stream_id).await?;

let mut sub = client.subscribe(stream_id, consumer, b"").await?;
while let Some(msg) = sub.recv().await {
    // Process at your own speed. The broker stops pushing once
    // `max_inflight` is reached and resumes as you ack.
    msg.ack();
}
```

The `recv()` call drains a client-side buffer that the broker pushes
into; flow control is enforced server-side by `max_inflight + Ack`.
Set `max_inflight = u32::MAX` for firehose / pure-push behaviour.

### Negative acknowledgement with delay

```rust
while let Some(msg) = sub.next().await {
    match process(&msg) {
        Ok(_) => msg.ack(),
        Err(_) => msg.nack_delay(5000), // retry after 5 seconds
    }
}
```

## Cron Scheduling

Register distributed cron jobs directly on the broker. Multiple workers can register the same name -- only one receives each fire (queue semantics). Crons survive reconnects automatically.

```rust
let cron = client.cron(b"billing-monthly")
    .every(b"0 0 1 * *")
    .tz(b"America/New_York")
    .run(|ctx| async move {
        process_billing(ctx.fire_count).await;
    })
    .await?;

// Later:
cron.stop().await?;
```

```typescript
const cron = await client.cron("billing-monthly")
    .every("0 0 1 * *")
    .tz("America/New_York")
    .run(async (ctx) => {
        await processBilling(ctx.fireCount);
    });

cron.stop();
```

Cron jobs live in memory -- if the broker restarts, clients re-register automatically on reconnect.

## Delayed Publish

Schedule message delivery for the future. Messages are persisted immediately -- if the broker restarts, delayed messages survive and deliver on time.

```rust
// Deliver this message 5 seconds from now
let reply = client.publish_delayed(stream_id, b"orders.reminder", payload.into(), 5000).await?;
```

```typescript
await client.publishDelayed("ORDERS", "orders.reminder", payload, 5000);
```

## Workflow Orchestration

Workflows are **entirely client-side**. The broker provides streams, consumer groups, and idempotent publish -- zero workflow-specific code runs in the broker. This means any language client can implement workflows using the same primitives.

### Example (Rust)

```rust
let wf = client.workflow(b"order-process")
    .trigger(b"orders.created")
    .trigger_stream(orders_stream_id)
    .step(b"validate", |ctx| async move {
        let order = validate(ctx.context)?;
        Ok(StepResult { context: order })
    })
    .compensate(b"validate", |ctx| async move {
        rollback_validation(ctx.context).await;
        Ok(StepResult { context: ctx.context })
    })
    .step(b"charge", |ctx| async move {
        let receipt = charge(ctx.context).await?;
        Ok(StepResult { context: receipt })
    })
    .compensate(b"charge", |ctx| async move {
        refund(ctx.context).await;
        Ok(StepResult { context: ctx.context })
    })
    .step(b"ship", |ctx| async move {
        let tracking = ship(ctx.context).await?;
        Ok(StepResult { context: tracking })
    })
    .max_retries(3)
    .max_context_size(256 * 1024)
    .ack_wait_ms(30_000)
    .max_inflight(10)
    .start().await?;

// Trigger manually (auto-trigger also works via trigger_stream)
let instance_id = wf.trigger(&client, b"initial context").await?;

// Stop processing
wf.stop();
```

### Features

| Feature | Description |
|---------|-------------|
| **Auto-trigger** | `.trigger_stream(id)` subscribes to an external stream and creates workflow instances on match. |
| **Saga / Compensation** | `.compensate()` registers rollback handlers per step. On permanent failure, compensations run in reverse for all completed steps. |
| **Dead Letter Queue** | After `max_retries` exhausted, task + error go to `_wf_{name}_dlq` stream. |
| **Context guard** | `max_context_size` (default 256 KB) rejects oversized payloads. |
| **Multi-worker distribution** | Consumer group with round-robin delivery. Each process gets its own consumer in the shared group. |
| **Idempotent transitions** | `publish_with_id` deduplicates step publishes. Survives broker restart. |
| **Suspend / Resume** | `.suspend_step()` parks a workflow instance until an external event arrives via `wf.resume()`. |
| **Cancel** | `wf.cancel(instance_id)` terminates a running or suspended instance. |
| **Source** | `.source(stream, subject)` triggers instances from an external stream. |

## Clustering

> **Messages are not replicated.** A message is stored only by the node that
> took it, whatever `replicas` its stream asks for, and is lost with that node.
> The broker warns about it at startup and when such a stream is created.

What a cluster shares today is its catalog: streams and consumers are agreed on
through Raft and exist on every node. It needs a build with the `cluster`
feature, which the Docker image does not have, and a `ARBITRO_DATA_DIR`.

- Create and delete on the leader. Any other node answers `InternalError`
  after half a second.
- After that error the change may still happen, if the leader had already sent
  it to the others. Creating the same stream again is safe.

## License

MIT
