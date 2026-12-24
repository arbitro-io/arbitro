# Arbitro

> [!WARNING]
> **Project Status: In Development**. Arbitro is currently in active development. APIs and wire protocols are subject to change. Not yet recommended for production use without prior testing.

**Arbitro** is a Stateful Flow Broker designed for high concurrency and low-latency message delivery. It is not just a message pipe; it is a reactive engine that uses KV state to control message flow efficiently.

New here? [How it works, in pictures](guides/HOW_IT_WORKS.md), and
[where it could go](guides/ROADMAP.md).

## Star Feature: `MaxSubjectInflight`

Arbitro's unique power is not "streams + consumers" -- that is table stakes. It is **per-subject, per-consumer flow control** with wildcard patterns, resolved at delivery time with O(1) atomics on the hot path.

```rust,no_run
use arbitro_client_tokio::{AckPolicy, Client, ClientError, ConsumerBuilder};

async fn gateway(client: &Client, orders: u32) -> Result<u32, ClientError> {
    ConsumerBuilder::new(b"gateway")
        .filter(b"orders.>")
        .ack_policy(AckPolicy::Explicit)
        .max_inflight(10_000)
        .max_subject_inflight(b"orders.premium.>", 30) // 30 per unique premium.*
        .max_subject_inflight(b"orders.basic.>", 10) // 10 per unique basic.*
        .max_subject_inflight(b"orders.freemium.>", 1) // 1 per unique freemium.*
        .create(client, orders)
        .await
}
```

One rule isolates an unbounded number of subjects. A saturated `orders.freemium.u_12345` does **not** impact `orders.freemium.u_12346` -- each unique subject is an independent credit pool.

## Key Features

- **Massive Subject Partitioning** -- millions of unique subjects, one rule.
- **High Throughput** -- optimized hot path, no GC pauses.
- **Crash-Safe Persistence** -- Magic Byte (0xAF) validation survives `SIGKILL`.
- **Parallel Architecture** -- publish never blocks on delivery.
- **Ack Timeout & Nack Delay** -- per-consumer timing wheel auto-nacks stale deliveries and supports delayed requeue.
- **Message Headers** -- zero-copy TLV key-value metadata attached to messages, transparent to consumers.

## Quick Start

The broker and its two libraries are in three repositories, which have to be
next to each other:

```bash
git clone https://github.com/arbitro-io/arbitro
git clone https://github.com/arbitro-io/arbitro-kit
git clone https://github.com/arbitro-io/arbitro-raft
cd arbitro
```

### From source

```bash
cargo install --path crates/arbitro-server                  # arbitro-server and arbitroctl
cargo install --path crates/arbitro-server --features tls   # with TLS
```

### Docker

```bash
docker compose up -d   # 127.0.0.1:9898
```

The image holds nothing but the broker (with TLS) and the libraries it needs, no
shell, and runs as user 65532. It reports its health to docker by itself.

### Kubernetes

```bash
kubectl apply -k deploy/k8s
```

One pod with one volume. Set the version of the image in `deployment.yaml`, and
create the secret that is described there: without it the broker lets everybody
in.

### Backup

Everything is in `ARBITRO_DATA_DIR`. Two ways are safe:

- Stop the broker and copy the directory.
- Take a snapshot of the whole volume at one moment, while the broker runs. It
  is then what a power cut would leave: with `ARBITRO_FSYNC_POLICY=none` the last
  messages may be missing, with `every` nothing that was confirmed is.

Copying the files one by one under a running broker is not: they would be from
different moments. To restore, put the directory back before the start, all of it
and with the same `ARBITRO_SHARDS`.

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

```text
INFO arbitro_server::server: listening addr=0.0.0.0:9898
INFO arbitro_server::observe::summary: broker state ready streams=4 consumers=12 messages=18302 bytes=4823104
```

Every `ARBITRO_METRICS_INTERVAL` seconds it then emits a metrics line with:

- **Gauges** (current state): `connections`, `streams`, `consumers`, `consumers_paused`,
  `ack_pending` (total in-flight unacked), `max_ack_pending` (worst-loaded consumer),
  `stream_messages`, `stream_bytes`.
- **Deltas this tick**: `published`, `delivered` (redeliveries included), `acked`,
  `nacked`, `drop_conn_write` (frames for a client that does not read).

```text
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
| `--healthcheck` | `arbitro-server --healthcheck`, with the environment of the broker | Exits `0` when `/health` says `200`, for a container without a shell. |
| `arbitroctl` (CLI) | Installed with the broker | `list-streams`, `list-consumers`, `create-stream`, `delete-stream`, `purge-stream`, `drain-subject`, `delete-message`, `delete-consumer`, `consumer-pending`. Talks to `ARBITRO_ADDR` (default `127.0.0.1:9898`), with `ARBITRO_TOKEN` if the broker wants one. |

## Usage

The examples here are short. The [Rust client](crates/arbitro-client-tokio/README.md)
shows everything it can do.

### Publish

```rust,no_run
use arbitro_client_tokio::{BatchEntry, Client, ClientConfig, ClientError, StreamBuilder};
use bytes::Bytes;

async fn publish() -> Result<(), ClientError> {
    let cfg = ClientConfig { addr: "127.0.0.1:9898".into(), ..ClientConfig::default() };
    let client = Client::connect(cfg).await?;
    let orders = StreamBuilder::new(b"ORDERS").filter(b"orders.>").create(&client).await?;
    let payload = Bytes::from_static(b"payload");

    // Does not wait
    client.publish(orders, b"orders.freemium.u1", payload.clone())?;

    // Waits until the broker has it
    client.publish_wait(orders, b"orders.new", payload.clone()).await?;

    let batch = [
        BatchEntry::new(b"orders.premium.u1", payload.clone()),
        BatchEntry::new(b"orders.premium.u2", payload),
    ];
    client.publish_batch_wait(orders, &batch).await?;
    Ok(())
}
```

### Publish with Headers

Attach arbitrary key-value metadata to messages. Headers are stored alongside the payload and delivered transparently -- consumers receive the user payload without header overhead.

```rust,no_run
use arbitro_client_tokio::{Client, ClientError};
use bytes::Bytes;

async fn publish(client: &Client, orders: u32, payload: Bytes) -> Result<(), ClientError> {
    // `msg-id` is a well-known key: the broker refuses the same one twice
    let headers: &[(&[u8], &[u8])] = &[(b"trace-id", b"abc-123"), (b"msg-id", b"order-abc-123")];
    client.publish_with_headers(orders, b"orders.created", headers, payload).await?;
    Ok(())
}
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

### Consume at your own speed

The broker delivers up to `max_inflight` messages, then waits for an ack before
it sends another. The default is 1000, the most is 65535.

```rust,no_run
use arbitro_client_tokio::{AckPolicy, Client, ClientError, ConsumerBuilder};

async fn work(client: &Client, orders: u32) -> Result<(), ClientError> {
    let consumer = ConsumerBuilder::new(b"worker")
        .filter(b"orders.basic.>")
        .max_inflight(10)
        .ack_policy(AckPolicy::Explicit)
        .create(client, orders)
        .await?;

    let mut sub = client.subscribe(orders, consumer, b"").await?;
    while let Some(msg) = sub.recv().await {
        match std::str::from_utf8(msg.data()) {
            Ok(_) => msg.ack(),
            Err(_) => msg.nack_delay(5_000), // again after 5 seconds
        }
    }
    Ok(())
}
```

## Cron Scheduling

Register distributed cron jobs directly on the broker. Multiple workers can register the same name -- only one receives each fire (queue semantics). Crons survive reconnects automatically.

```rust,no_run
use arbitro_client_tokio::{Client, ClientError};

async fn billing(client: &Client) -> Result<(), ClientError> {
    let cron = client.cron(b"billing-monthly")
        .every(b"0 0 1 * *")
        .tz(b"America/New_York")
        .run(|ctx| async move {
            println!("bill number {}", ctx.fire_count);
        })
        .await?;

    // Later:
    cron.stop().await
}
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

Schedule message delivery for the future, at most 7 days ahead. Messages are persisted immediately -- if the broker restarts, delayed messages survive and deliver on time.

```rust,no_run
use arbitro_client_tokio::{Client, ClientError};
use bytes::Bytes;

async fn remind(client: &Client, orders: u32, payload: Bytes) -> Result<(), ClientError> {
    // 5 seconds from now
    client.publish_delayed(orders, b"orders.reminder", payload, 5_000).await?;
    Ok(())
}
```

```typescript
await client.publishDelayed("ORDERS", "orders.reminder", payload, 5000);
```

## Workflow Orchestration

Workflows are **entirely client-side**. The broker provides streams, consumer groups, and idempotent publish -- zero workflow-specific code runs in the broker. This means any language client can implement workflows using the same primitives.

### Example (Rust)

```rust,no_run
use arbitro_client_tokio::{Client, ClientError, StepContext, StepResult};

async fn ship_orders(client: &Client, orders: u32) -> Result<(), ClientError> {
    let wf = client.workflow(b"order-process")
        .trigger(b"orders.created")
        .trigger_stream(orders)
        .step(b"charge", |ctx: StepContext| async move {
            Ok(StepResult { context: [b"paid: ", &ctx.context[..]].concat() })
        })
        // Called when `ship` fails for good
        .compensate(b"charge", |ctx: StepContext| async move {
            println!("order {} is refunded", ctx.instance_id);
            Ok(StepResult { context: ctx.context })
        })
        .step(b"ship", |ctx: StepContext| async move {
            println!("order {} is on its way", ctx.instance_id);
            Ok(StepResult { context: ctx.context })
        })
        .max_retries(3)
        .start().await?;

    // A message in the stream starts an instance, and so does this
    wf.trigger(client, b"initial context").await?;

    // Take no more tasks, and finish the ones that run
    wf.stop();
    wf.stopped().await;
    Ok(())
}
```

### Features

| Feature | Description |
|---------|-------------|
| **Auto-trigger** | `.trigger_stream(id)` subscribes to an external stream and creates workflow instances on match. |
| **Saga / Compensation** | `.compensate()` registers rollback handlers per step. On permanent failure, compensations run in reverse for all completed steps. |
| **Dead Letter Queue** | After `max_retries` exhausted, task + error go to `_wf_{name}_dlq` stream. |
| **Context guard** | `max_context_size` (default 256 KB) rejects oversized payloads. |
| **Multi-worker distribution** | All processes share the tasks, and go on with the ones of a process that died. |
| **Idempotent transitions** | `publish_with_id` deduplicates step publishes. Survives broker restart. |
| **Suspend / Resume** | `.suspend_step()` parks a workflow instance until an external event arrives via `wf.resume()`. |
| **Cancel** | `wf.cancel(instance_id)` ends an instance that is suspended. One that is running goes on. |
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
