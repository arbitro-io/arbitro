# arbitro-client-tokio

Rust client for the [Arbitro](https://github.com/arbitro-io/arbitro) message broker.

## Publish

```rust,no_run
use arbitro_client_tokio::{BatchEntry, Client, ClientConfig, ClientError, StreamBuilder};
use bytes::Bytes;

async fn publish() -> Result<(), ClientError> {
    let cfg = ClientConfig { addr: "127.0.0.1:9898".into(), ..ClientConfig::default() };
    let client = Client::connect(cfg).await?;
    let payload = Bytes::from_static(b"payload");

    let stream_id = StreamBuilder::new(b"ORDERS")
        .filter(b"orders.>")
        .idempotency_window_ms(60_000)
        .create(&client)
        .await?;

    // Does not wait. A message the broker refuses is only counted
    client.publish(stream_id, b"orders.new", payload.clone())?;

    // Waits until the broker has it. The reply is its seq, a little-endian u64
    client.publish_wait(stream_id, b"orders.new", payload.clone()).await?;

    // The same id again within the window is refused as a duplicate
    client.publish_with_id(stream_id, b"orders.new", b"order-abc-123", payload.clone())?;

    let batch = [
        BatchEntry::new(b"orders.a", payload.clone()),
        BatchEntry::with_msg_id(b"orders.b", b"dedup-key", payload.clone()),
    ];
    client.publish_batch_wait(stream_id, &batch).await?;

    // Delivered after 5 seconds. At most 7 days
    client.publish_delayed(stream_id, b"orders.reminder", payload, 5_000).await?;
    Ok(())
}
```

## Publish with Headers

Attach arbitrary key-value metadata to messages. Headers are persisted alongside the payload and stripped on delivery -- consumers always receive only the user payload.

```rust,no_run
use arbitro_client_tokio::{Client, ClientError};
use bytes::Bytes;

async fn publish(client: &Client, stream_id: u32, payload: Bytes) -> Result<(), ClientError> {
    // `msg-id` is a well-known key: it dedups like `publish_with_id`
    let headers: &[(&[u8], &[u8])] = &[(b"trace-id", b"abc-123"), (b"msg-id", b"order-abc-123")];
    client.publish_with_headers(stream_id, b"orders.created", headers, payload).await?;
    Ok(())
}
```

Headers use a zero-copy TLV wire format (defined in `arbitro-proto::wire::msg_headers`). The broker stores them with the entry using the `HAS_HEADERS` flag and strips them at delivery time so consumers see only the user payload.

## Subscribe

```rust,no_run
use arbitro_client_tokio::{AckPolicy, Client, ClientError, ConsumerBuilder};

async fn consume(client: &Client, stream_id: u32) -> Result<(), ClientError> {
    let consumer = ConsumerBuilder::new(b"worker")
        .filter(b"orders.>")
        .max_inflight(100)
        .ack_policy(AckPolicy::Explicit)
        .create(client, stream_id)
        .await?;

    // An empty filter is the one of the consumer
    let mut sub = client.subscribe(stream_id, consumer, b"").await?;
    while let Some(msg) = sub.recv().await {
        println!("{} bytes", msg.data().len());
        msg.ack();
    }
    Ok(())
}
```

`ack()` waits for nothing. `msg.ack_sync().await` waits until the broker has the
ack: `true` if it took it, `false` if the message was acked before or is to be
delivered again. Every call is a round-trip, so use it where you have to know.

## Persistent Redelivery Dedup (ackstore)

The broker delivers at-least-once, so a crash between "processed" and
"acked" can lead to a redelivery. To skip work already done — even across a
process restart — attach a durable dedup store keyed by
`(stream_name, consumer_name, seq)`:

```rust,no_run
use arbitro_client_tokio::{Client, ClientConfig, ClientError, WalConfig};

async fn consume_once(stream_id: u32, consumer: u32) -> Result<(), ClientError> {
    // The store, and the directory it lives in, is ordinary client config
    let cfg = ClientConfig {
        addr: "127.0.0.1:9898".into(),
        ack_store: Some(WalConfig::new("/var/lib/app/ackstore")),
        ..ClientConfig::default()
    };
    let client = Client::connect(cfg).await?;

    // The store knows a consumer by its names
    let mut sub = client.subscribe_dedup("orders", "worker", stream_id, consumer, b"").await?;
    while let Some(msg) = sub.recv().await {
        println!("{} bytes", msg.data().len());
        msg.ack(); // written to the WAL: it does not come back, also after a restart
    }
    Ok(())
}
```

On `ack`, the message's `seq` is recorded into the log. On delivery, a
lock-free `(min,max)` bounds probe skips any `seq` already recorded (the
redelivery is silently re-acked). While the store remembers anything, the
client asks the broker every second how far the consumer got, and forgets all
up to there: the broker never delivers those again. With `AckPolicy::None` the
broker keeps no progress, so the store keeps it all.

A consumer that is deleted and created again under the same name starts over at
the broker. The store recognizes what it has not forgotten: the key is the
**names**, not the numeric `consumer_id`.

The [`Store`] trait is pluggable: `Wal` is the durable backend,
`MemoryStore` an in-process one; a future infra swap needs no hot-path
changes. (This WAL replaced the old optional SQLite cold tier — there is no
longer any `rusqlite` dependency.) `Client::connect_with_ackstore(cfg, store)`
remains available for a custom `Store` implementation and takes precedence over
`cfg.ack_store`.

### Where the WAL is stored

`ClientConfig::ack_store` is `None` by default: no dedup store, plain
at-least-once. When set, the directory comes from, in order:

1. `WalConfig::new("/explicit/path")` — what a packaged service should do.
2. `$ARBITRO_ACKSTORE_DIR` — operator override, no code change, honoured
   identically by the Rust, Go and TS clients.
3. The platform state directory, used by `WalConfig::default()`:

   | platform    | default directory                                  |
   |-------------|----------------------------------------------------|
   | Linux / BSD | `$XDG_STATE_HOME/arbitro/ackstore`, else `~/.local/state/arbitro/ackstore` |
   | macOS       | `~/Library/Application Support/arbitro/ackstore`    |
   | Windows     | `%LOCALAPPDATA%\arbitro\ackstore`                   |

4. Nothing resolvable (no `HOME`/`%LOCALAPPDATA%`, e.g. a bare systemd unit)
   → `StoreError::NoDefaultDir`.

There is deliberately **no** cwd-relative and **no** temp-dir fallback. A
cwd-relative store moves whenever the service is started from a different
directory, and a temp store is erased on reboot — both silently resurrect the
duplicate processing the store exists to prevent, while looking healthy. An
explicit error naming the two fixes is better than either.

`Wal::dir()` reports the resolved path; log it at startup.

### One writer per directory

`Wal::open` takes an OS advisory lock (`flock` on unix, exclusive share mode on
Windows) on `<dir>/ackstore.lock` and returns `StoreError::Locked` if another
live process already holds it. This is enforced rather than documented because
two writers do not merely corrupt bytes: each numbers slots from its own
counter, so after a restart replay attributes one process's records to the
other's `(stream, consumer)` — and a false `seen()` hit is a message whose
handler never runs. The lock is released by the kernel when the process exits,
so a crash never wedges the directory. It does not extend across a network
filesystem; a WAL shared between hosts is not supported.

Run two clients concurrently? Give each its own directory.

## Service (Request/Reply RPC)

Build named services with automatic stream/consumer creation, handler dispatch, and correlated request/reply.

```rust,no_run
use arbitro_client_tokio::{Client, ClientError};
use bytes::Bytes;

async fn greet(client: &Client) -> Result<(), ClientError> {
    let greeter = client.service("greeter").max_inflight(1000).build().await?;

    // What it returns goes to the requester. An empty `Vec` is no reply, and
    // after an `Err` it is called again a little later
    greeter.handle(b"hello", |req| async move {
        let name = String::from_utf8(req.data().to_vec())?;
        Ok(format!("hello {name}").into_bytes())
    });

    let gateway = client.service("gateway").build().await?;
    let reply = gateway.request("greeter", b"hello", Bytes::from_static(b"Ada"), 5_000).await?;
    assert_eq!(&reply[..], b"hello Ada");

    // Does not wait for a reply
    gateway.send("greeter", b"hello", Bytes::from_static(b"Bob")).await?;

    // Takes no more requests, and finishes the ones that run
    greeter.close();
    greeter.stopped().await;
    Ok(())
}
```

Start the same service in as many processes as you like: they share its requests, `max_inflight` is for all of them together, and a request whose process dies goes to another one. So a handler has to stand being called twice for the same request.

A handler for `card` also gets `card.charge`, unless that has a handler of its own. The handle that `handle` returns can be dropped; its `stop()` takes the handler away.

All clients agree on these names:

| What | Name |
|------|------|
| Stream | `_svc-<name>`, with the subjects `_svc.<name>.>` |
| Group of the workers | `_svc-<name>-worker` |
| Requests | `_svc.<name>.m.<method>` |
| Replies | `_svc.<name>._re.<instance>.<number>` |
| Reply address | `[0xFF][stream_id LE u32][reply subject bytes]` |

What nobody took within an hour is deleted.

## Workflow Orchestration

Client-side workflow pipelines over Arbitro streams. The broker has no workflow-specific code -- everything uses streams, consumer groups, and idempotent publish.

Start the same workflow in as many processes as you like: they share its tasks, and an instance goes on in another one when its process dies. A handler runs at least once for each step, so it has to stand being called again.

### WorkflowBuilder API

One of `trigger` and `source` is required.

| Method | Signature | Description |
|--------|-----------|-------------|
| `trigger` | `(subject: &[u8]) -> Self` | Subject pattern that triggers new instances. |
| `trigger_stream` | `(stream_id: u32) -> Self` | Auto-subscribe to this stream for the trigger subject. |
| `source` | `(stream_name: &[u8], subject: &[u8]) -> Self` | External stream as event source for triggers. |
| `step` | `(name: &[u8], handler) -> Self` | Append a processing step. |
| `suspend_step` | `(name: &[u8], timeout_ms: u64, run, on_resume) -> Self` | Step that can suspend (park) and wait for external resume. `0` waits for ever. |
| `on_timeout` | `(handler) -> Self` | Timeout handler for the preceding suspend step. Without one, a timeout counts as a permanent failure. |
| `compensate` | `(step_name: &[u8], handler) -> Self` | Rollback handler for the step of that name. When a later step fails for good they run one at a time, the last step first. |
| `max_retries` | `(n: u8) -> Self` | How often a failing handler is called again before its task goes to the dead letters (default: 3). |
| `max_context_size` | `(bytes: usize) -> Self` | Max context payload in bytes (default: 256 KB). |
| `ack_wait_ms` | `(ms: u32) -> Self` | How long a handler may take before another worker gets its task too (default: 30000). |
| `max_inflight` | `(n: u16) -> Self` | Tasks handled at once, by all workers together (default: 1000). |
| `start` | `() -> Result<WorkflowHandle>` | Open the streams, join the workers and take tasks. |

### WorkflowHandle API

| Method | Signature | Description |
|--------|-----------|-------------|
| `trigger` | `(&self, client, context: &[u8]) -> Result<String>` | Trigger a new workflow instance. Returns the instance ID, unique in all processes. |
| `trigger_with_id` | `(&self, client, instance_id: &str, context: &[u8]) -> Result<()>` | Trigger with an instance ID of your own. Within five minutes the same ID again is `IdempotencyDuplicate`. |
| `resume` | `(&self, client, instance_id: &str, event: &[u8]) -> Result<()>` | Resume a suspended workflow instance. |
| `cancel` | `(&self, client, instance_id: &str) -> Result<()>` | Cancel a suspended workflow instance. One that is running goes on. |
| `stop` | `(&self)` | Take no more tasks. Dropping the handle does the same. |
| `stopped` | `async (&self)` | Resolves when the last running handler is done. Wait for it before you close the client. |
| `task_stream_id` | `(&self) -> u32` | Internal task stream ID. |
| `dlq_stream_id` | `(&self) -> u32` | Dead letter queue stream ID. |
| `name` | `(&self) -> &[u8]` | Workflow name. |

### Basic Example

```rust,no_run
use arbitro_client_tokio::{Client, ClientConfig, StepContext, StepResult, StreamBuilder};

async fn charge(order: &[u8]) -> Result<Vec<u8>, String> {
    Ok([b"paid: ", order].concat())
}

async fn refund(order: &[u8]) {
    println!("{} bytes given back", order.len());
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let cfg = ClientConfig { addr: "127.0.0.1:9898".into(), ..ClientConfig::default() };
    let client = Client::connect(cfg).await?;

    let orders = StreamBuilder::new(b"ORDERS").filter(b"orders.>").create(&client).await?;

    let wf = client.workflow(b"order-process")
        .trigger(b"orders.created")
        .trigger_stream(orders)
        .step(b"charge", |ctx: StepContext| async move {
            Ok(StepResult { context: charge(&ctx.context).await? })
        })
        // Called when `ship` fails for good
        .compensate(b"charge", |ctx: StepContext| async move {
            refund(&ctx.context).await;
            Ok(StepResult { context: ctx.context })
        })
        .step(b"ship", |ctx: StepContext| async move {
            println!("order {} is on its way", ctx.instance_id);
            Ok(StepResult { context: ctx.context })
        })
        .max_retries(3)
        .max_context_size(256 * 1024)
        .ack_wait_ms(30_000)
        .max_inflight(10)
        .start().await?;

    let instance_id = wf.trigger(&client, b"order-123-payload").await?;
    println!("started instance {instance_id}");

    tokio::signal::ctrl_c().await?;
    wf.stop();
    wf.stopped().await;
    Ok(())
}
```

### Suspend / Resume / Cancel

```rust,no_run
use arbitro_client_tokio::{
    Client, ClientError, ResumeContext, StepContext, StepOutcome, StepResult, TimeoutContext,
};

async fn authorize(client: &Client) -> Result<(), ClientError> {
    let wf = client.workflow(b"payment-auth")
        .trigger(b"payments.initiated")
        .suspend_step(b"wait-auth", 30_000,
            // `0`: the timeout of the step counts
            |ctx: StepContext| async move {
                Ok(StepOutcome::Suspend { state: ctx.context, timeout_ms: 0 })
            },
            |resume: ResumeContext| async move {
                Ok(StepResult { context: [resume.state, resume.event].concat() })
            },
        )
        .on_timeout(|timeout: TimeoutContext| async move {
            Ok(StepResult { context: timeout.state })
        })
        .step(b"finalize", |ctx: StepContext| async move {
            Ok(StepResult { context: ctx.context })
        })
        .start().await?;

    // An id of your own: an instance of that name begins once
    wf.trigger_with_id(client, "payment-abc-123", b"payload").await?;

    // Later, when the payment is confirmed
    wf.resume(client, "payment-abc-123", b"confirmed").await?;

    // Or nobody is going to confirm it
    wf.cancel(client, "payment-abc-456").await?;
    Ok(())
}
```

### Source (External Stream Triggers)

```rust,no_run
use arbitro_client_tokio::{Client, ClientError, StepContext, StepResult, WorkflowHandle};

async fn follow(client: &Client) -> Result<WorkflowHandle, ClientError> {
    client.workflow(b"event-driven")
        .source(b"external-events", b"events.>")
        .step(b"process", |ctx: StepContext| async move {
            Ok(StepResult { context: ctx.context })
        })
        .start().await
}
```

## Stream Management

```rust,no_run
use arbitro_client_tokio::{Client, ClientError};

async fn clean_up(client: &Client) -> Result<(), ClientError> {
    client.delete_message(b"ORDERS", 42).await?;
    client.drain_subject(b"ORDERS", b"orders.new").await?;
    client.purge_stream(b"ORDERS").await?;
    client.delete_stream(b"ORDERS").await?;
    Ok(())
}
```

`replicas` of a stream is stored, but the broker keeps its messages on one node only.

## License

MIT
