# Changelog

All notable changes to `arbitro-server` (and the in-tree Rust reference client
`arbitro-client-tokio`) are documented here. Format follows
[Keep a Changelog](https://keepachangelog.com/); this project uses SemVer with
the pre-1.0 interpretation (breaking changes may land on a minor bump).

## [0.9.0] — 2026-12-24

### Behaviour change — stream limits are enforced

`max_msgs`, `max_bytes`, `max_age_secs` and `work_queue` were accepted, stored
and mostly ignored. They now do what they say, **also to messages stored
before the upgrade**: when the broker starts, a stream over its limit loses its
oldest messages. Check the limits of your streams before you upgrade.

- A stream over `max_msgs` or `max_bytes` drops its oldest messages (discard
  `old`) or refuses the publish with `StreamFull` (discard `new`). Publishers
  racing for the last place can no longer overshoot it.
- An expired message is not delivered, and its space is freed.
- Acking a message of a `work_queue` stream deletes it.
- A publish with a reply address obeys the quota and the idempotency window
  like any other.
- A setting without effect is named in the log: more than one replica, the
  retention `interest`, and a retention or discard that does not exist.

### Behaviour change — a consumer has a `max_inflight` by default

**A consumer with acks that sets no `max_inflight` gets 1000.** It had no limit,
also one created before the upgrade. The broker sent all that was in the stream
at once, and the reply to a publish made by the handler had to wait behind it: with
more than 64 MiB on its way every such publish timed out.

- A consumer that holds more than 1000 messages before it acks them has to ask for
  more, 65,535 at most. There is no "no limit" any more: `0` is 1000 too.
- Nothing changes without acks (`AckPolicy::None`).
- The clients ask for the 1000 themselves, so that an older broker does not take it
  for no limit. **Upgrade the broker first:** an older one refuses a client that asks
  for 1000 for a consumer that was created without a limit, with
  `InvalidConsumerConfig`.
- In the clients a service has 1000 as well, it was 1024, and so has a workflow, it
  was 10. Set less for a workflow whose steps call something that cannot take 1000 at
  once.

### Behaviour change — settings and permissions count

- **A setting that cannot be understood stops the start.** A typo in
  `ARBITRO_FSYNC_POLICY` ran without fsync, one in a number used the default,
  and TLS or cluster settings were ignored by a build without the feature. The
  broker now names every wrong variable and exits with an error. An empty
  variable is not set.
- **`ARBITRO_AUTH_USERS` is enforced.** Its permissions were read and never
  looked at: a user with `consume` could delete every stream. What a user may
  not do is now refused with the new code `PermissionDenied` (`0x0103`), and the
  connection stays open. Give `admin` to the users that create streams. The
  shared `ARBITRO_AUTH_TOKEN` still allows everything.
- `ARBITRO_SHARDS` is taken from the data when it is not set. A data directory
  could not be moved to a machine with another number of CPUs.
- `ARBITRO_LOG` counts from the start, not only after a `SIGHUP`, and the
  default is `info` for all parts: a damaged segment was not logged.
  `SIGHUP` turns the details on, and off again.
- API: `Config::from_env` and `Config::validate` return a `Result`, `Config` has
  `auth_users`, and `Authenticator::new` replaces `from_config`.

### Behaviour change — crons

- The time zone of a cron counts. It was stored and ignored: every cron ran in
  UTC. A zone that does not exist is refused.
- `overlap: false` holds: the next fire waits for the ack of the last one, up to
  `timeout_ms`. It came after one interval, acked or not.
- A schedule that cannot be read is refused with the new code `InvalidSchedule`
  (`0x0601`) instead of `InternalError`. The cron library is stricter now: a few
  patterns that used to pass are refused, such as a weekday of `L` alone.
- `fire_time_ms` is the time the cron was due, not when the broker got to it.
- A cron that is refused, deleted or created again no longer uses up a place of
  its connection's quota.

### Behaviour change — workflows of the Rust client

A workflow lost or repeated work whenever its process died, was started twice
or was restarted. It is rebuilt, and its messages keep their format:

- Two processes gave their instances the same ids, so the broker took the second
  one for a duplicate and dropped it. Ids are now unique, and
  `WorkflowHandle::trigger` returns a `String`.
- All workers of a workflow share its tasks, and take over from one that died.
  `max_inflight` is now for **all of them together**, not for each.
- An instance that waits survives a restart, and its timeout is kept by the
  broker. Any worker can resume it, also one that was started later.
- A handler that panics is called again like one that returns an error. After
  `max_retries` the task goes to the dead letters, and the compensations run one
  at a time, the last step first.
- A timeout without `on_timeout` is a dead letter. The instance just stopped.
- A source is enough to start a workflow; `trigger` is no longer required.
- `WorkflowHandle::stopped()` waits for the handlers that still run.

### Behaviour change — services of the Rust client

Old and new instances of a service work side by side, so they can be replaced one
at a time.

- Two processes gave their first service the same instance number, and one could
  get the reply to the request of the other.
- All instances use one consumer for the requests and one for the replies. Every
  instance left two of its own in the broker for ever. **Delete the old ones,**
  `_svc-<name>-worker-<n>` and `_svc-<name>-reply-<n>`, with
  `arbitroctl delete-consumer _svc-<name> <consumer>`, when
  the last old instance is gone and a new one has started. Without either, the new
  one handles the requests of the last hour again.
- Replies come in below `_svc.<name>._re.`; it was `_r.`. The reply address in a
  request says where, so nobody has to know.
- `max_inflight` is now for all instances together. Over 65,535 it is refused:
  65,536 meant no limit.
- A handler for `get` was also called for `get_all`. It now gets `get` and
  `get.<anything>`, and of two that match the longer name counts.
- A handler that panics is called again like one that returns an error, after
  250 ms. A request that nobody could handle came back at once, thousands of
  times a second.
- `ServiceHandle::stop()` takes its handler away. It did nothing.
- `Service::close()` ends the requests that wait for a reply, and
  `Service::stopped()` waits for the handlers that still run.

### Behaviour change — acks of the Rust client

- Acks, nacks and all other frames leave in the order of the calls. An
  unsubscribe could overtake the last acks, and their messages came back.
- With more than 4,096 acks waiting, the rest was put aside and thousands never
  left. There is one queue now, without a limit.
- Removed with it: `ClientConfig::ack_queue_capacity` and `ack_pending_ttl`,
  `Client::pending_hot_count` and `oldest_pending_age_ms`, and the metrics
  `acks_deferred`, `acks_expired`, `acks_confirmed` and
  `suspicious_seq_over_high`.

### Fixed — TLS

- A program with both the broker's and the client's TLS panicked at the first
  handshake.
- The certificate roots of the client no longer hold the ones whose private keys
  leaked (RUSTSEC-2026-0381, RUSTSEC-2026-0382).

### Fixed — broker

- The answer to an `AckBatch` counted messages as `accepted` that the consumer
  was never given.
- A full disk killed the broker (`SIGBUS`). It now refuses the publish with
  `InternalError`, says so in the log once, and takes messages again when there
  is room. On Linux 5.14 or newer.
- A refused publish used up its `msg_id`, so the retry was answered
  "duplicate" and the message was lost.
- After a restart, a stream refused as duplicates the ids of other streams of
  its shard, and those of a deleted stream with the same name.
- One message that nobody acked brought back, after a restart, every message
  that was acked after it. Now it comes back alone.
- Purged messages came back after a restart when their segment was sealed.
- Purging or deleting a stream freed nothing. The space is now given back.
- A broker that cannot read its journal or its metadata log refuses to start.
  It used to log the error and serve without the data. So does one whose record of
  a stream is broken before others: they took its id, and lost their messages.
- Deleting a cron that does not exist is no longer `InternalError`.
- Streams or consumers created at the same moment could swap their messages and
  their progress at the next restart.
- Half a record at the end of the metadata log, as a power cut leaves it, hid
  everything written after it from later restarts.
- The metadata log grew for ever with the progress of consumers. It is now
  rewritten when it is long. Older brokers can read the result.
- A subscribe that raced with the delete of its consumer brought half of it
  back, and the consumer could not be created again.
- `list_streams` and `list_consumers` ignored `offset` and `limit`. Clients
  that read page by page got everything on every page.
- With `ARBITRO_FSYNC_POLICY=every`, a publish that the disk refused was
  confirmed, and what a shard notes down about a new stream was not synced.
- A `shards.toml` that a power cut left empty was taken for a new data
  directory. The broker now says that it is damaged, and does not start.
- A client that published faster than it read the answers was cut off, and what
  it had sent by then was lost. It now has to wait, and is not cut off.
- A stream could have 6,250 delayed messages waiting, now 125,000. The whole
  broker could have 100,000, now 500,000. Together they take up to 256 MB.
- Nacks that a client sent in one frame all waited as long as the longest one.
- One member of a queue group could get every message and the others none: two
  workers of a service that answers each call did. They now take turns.
- `max_subject_inflight` held back every consumer of the stream, not only the
  one that asked for it, and stayed when that one was deleted. It is now of its
  consumer alone, also inside a queue group.
- A `max_subject_inflight` of `0` stopped the subject for good, and nothing said
  so. It is no limit, like every other `0`, also for one subject beside a limit
  for a pattern.
- What a subscription left without an ack was not always given to the others of
  its consumer or group. It was lost when it was handed on more than once, when
  the one that took it was still behind, when more than 64 subscriptions were
  gone, and when several of one socket had filters that overlap.
- A subscription that took over the same message from two that were gone had one
  place less in its window from then on.
- An `Unsubscribe` with the wrong consumer was answered "ok", and the
  subscription went on without counting. It still leaves it open, and counts it.
  A subscription with the id of one that is open for another consumer is refused
  with `InvalidSubscriptionFilter`.
- The subscriptions of a deleted consumer counted until their connection ended:
  one that made and deleted consumers could not subscribe any more after 10,000.
- A subscriber of one literal subject got nothing when somebody else was
  subscribed to another one with the same 32-bit hash.
- The broker kept about 85 bytes for every connection that had ever subscribed.
- A health probe that was being answered while the broker stopped could panic.
- A damaged index of a segment was believed, and hid messages that were there. It
  now has a checksum: a segment whose index does not match is read again. The
  index files of older brokers are still read. An older broker does not take the
  new ones, and reads those segments whole.
- `arbitroctl create-stream` was always refused: it asked for every subject. It
  now takes `NAME.>`, or what `--filter` says. A number it cannot read is an
  error, it was no limit. New: `delete-message` and `delete-consumer`.

### Fixed — deployment

- `docker compose up` could not build the image. It now needs `arbitro-kit` and
  `arbitro-raft` next to this repository, and opens its port to this machine
  only.
- The image has TLS, and reports its health to docker.
- The image was linked with musl, whose malloc lets one thread in at a time. With
  glibc, four connections publish 7.4M messages a second, not 4.4M. It has 12 MB,
  not 8.
- Kubernetes: an update waited for ever for the volume of the old pod, the
  broker could not write to its volume, and the probes only opened a socket. The
  version of the image is fixed. `kubectl apply -k deploy/k8s`.

### Fixed — clusters

- A node that started again carried out every change since the beginning once
  more: a stream deleted and created again lost its messages. It now goes on
  from where it was.
- A create or delete refused by a node that did not lead could still happen,
  once that node became the leader.
- **Upgrading a cluster:** a node refuses to start on the raft log of an older
  version. Stop all nodes, delete `raft/` in the data directory of each, start
  them, and create the streams and consumers again.

### Fixed — Rust client

- One full subscription stopped the whole connection: replies, pongs and every
  other subscription waited behind it.
- Acks and nacks were dropped while the client was closing.
- A reconnect lost the subscriptions past the 64th, and the crons.
- `publish_batch_wait` returned after the first chunk of a large batch.
- Requests and dials have deadlines.
- `upsert_stream` said that every stream was new. `upsert_consumer` said "it was
  there" about one that the broker had refused to create.
- A subscription opened right after connecting, or during a reconnect, could be
  opened twice, and the messages that waited for it came twice.
- The ackstore remembered every ack until the next reconnect. It now forgets
  them while it is connected.
- The log of the ackstore grew for ever, 29 bytes for each ack. It is now
  rewritten at 8 MiB (`WalConfig::compact_at_bytes`).
- With a full ackstore, a million acks, each ack took 0.35 ms: it now takes
  0.35 µs. And a restart no longer brings back more than `WalConfig::max_cap`.
- An ack during a snapshot of the ackstore (`WalConfig::snapshot_every_n`, off
  by default) could be forgotten at the next start.
- While one more subscription of a `fanout` consumer was being opened, the ones
  that were there missed messages.
- A subscription that the broker refuses after a reconnect ends. The client asks
  for all of them in `SubscribeBatch` frames, so **a reconnect needs a broker
  0.8.0 or newer**.

### Performance

- Frames queued on a connection leave in one write: a single connection
  publishing one message at a time went from 1.2 to 3.2 million a second.
- Replies no longer go through one lock that every connection shares: four
  connections publishing went from 2.5 to 8.4 million a second.
- A connection no longer waits for each ack to be carried out: batches went from
  0.9 to 4.4 million acks a second. What it sends next may overtake an ack: a
  publish right after one can still find a full `work_queue` stream full.
- Storing a message of 64 bytes went from 162 to 93 ns, one of 4 KB from 2.1 to
  1.7 µs. The files are the same.
- Purging 5,000 messages on disk went from 10.8 s to 1.3 ms.
- A full segment is synced and indexed in the background. Publishers waited for
  it, 50 ms for every 64 MB: batches to disk went from 2.4 to 3.4 million
  messages a second with one connection, from 4.2 to 7.7 with four. Nor do they
  wait for the segment before it: on a slow disk that took up to 200 ms.
- Nothing is allocated for a message, neither when it is published (1 allocation,
  3 or 4 with a `msg_id`) nor when it is delivered and acked (4). While its
  `msg_id` is remembered, a message takes 227 bytes of memory, not 331.
- With `ARBITRO_FSYNC_POLICY=every` a batch costs one disk sync, not one for each
  message: batches of 256 went from 770 to 33,000 messages a second.
- A broker with 4,000 streams and 4,000 consumers starts in 81 ms instead of
  2.2 s. The time grew with the square of the streams.
- A client that leaves with many subscriptions no longer stops its shard: with
  2,000 patterns the others waited 2.4 s, now 1.4 ms. Subscribing to those 2,000
  went from 4.3 to 0.2 s, and 5,000 literal subjects no longer cut the client
  off.
- A `SubscribeBatch` is opened in one go, not one entry after the other. 5,000
  subscriptions in batches of 500 keep the broker busy for 14 ms.
- The Rust client with 5,000 subscriptions on one consumer opens them in 0.03 s
  instead of 1.5, has them back 0.03 s after a cut instead of 2.2, and closes
  them in 3 ms instead of 1.8 s.
- Deleting a stream with 1,000 subscriptions went from 6.5 to 0.24 ms.
- A consumer with 1,000 subscriptions works off a backlog at 2.4 million messages
  a second or more, not 0.18, and one with 5,000 at 0.27, not 0.03.
- 5,000 subscriptions closed one by one keep the broker busy for 11 ms, not for
  1.9 s.

### Added

- `arbitro-server --healthcheck` asks the broker at `ARBITRO_HEALTH_LISTEN`
  whether it is alive, for a container without a shell.
- The README says how to back up a broker.
- **`Message::ack_sync()`** is an ack that waits until the broker has it, and says
  whether the broker waited for it. The other clients have it too. `ack()` is as it
  was. On the wire it is an `Ack` or a `BatchAck` with the header flag `ACK_REQ`,
  which the broker ignored there until now: it answers a `RepOk` with the number of
  entries that were in flight. An older broker does not answer.
- `Client::closed()` waits until the client is closed for good.
- `TlsConfig::root_ca_pem`: the client trusts a certificate authority of your
  own. `TlsConfig` has a `Default`.

### Dependencies

- `cargo deny --all-features check` passes. arc-swap 1.9.5 fixes undefined
  behaviour on the publish path. chrono, rustls-pemfile and aws-lc-rs are gone.
- Rust 1.92 or newer is needed, as `arbitro-kit` always did. Cargo now says so.

## [0.8.0] — 2026-08-17

### Added — `SubscribeBatch`: N subscriptions in one round-trip

An application that opens a hundred filtered subscriptions used to pay a
hundred round-trips. The broker's work per subscription is a filter check and
a binding, so the trip was nearly the whole cost.

- **`SubscribeBatch` (0x0303)** — body `{ entries: [Subscribe] }`. Entries are
  exactly the single-`Subscribe` body and run the identical admission rules;
  `consumer_id` is per entry, so one frame may span several consumers. Capped
  at 1024 entries.
- **`RepSubscribeBatch` (0x0304)** — body `{ ok, errors, fanout_consumers }`.
  Only **rejections** are listed: the client allocates every `subscription_id`
  before sending, so an id absent from `errors` was accepted. MQTT's SUBACK
  has to return a code per filter because there the server owns subscription
  identity; here it does not.
- A rejected entry does not abort its peers. When every entry failed for the
  same reason — an unknown `consumer_id` is the usual case — the reply
  collapses to a single `RepError` rather than repeating one code N times.
- `Subscribe` is unchanged on the wire and in behaviour.

### Breaking — a stream owns its slice, outright and alone

Catalog admission rules are now enforced, in one place (`transport::rules`),
and three of them reject configurations the broker used to accept:

- **A stream may not claim `>`.** It captures every subject, so it overlaps
  every peer by construction and no second stream could ever exist. A stream
  must declare a bounded slice.
- **Two streams may not claim overlapping slices.** `orders.premium.>` is
  refused next to `orders.>`, because `orders.premium.1` would belong to both
  and neither would be authoritative.
- **A consumer's filter must stay inside its stream's slice, and a
  subscription's inside its consumer's.** Reaching outside used to succeed and
  then quietly deliver nothing.

Existing deployments that create a stream with `subject_filter = ">"` stop
working on upgrade. Give each stream the slice it actually publishes under.

### Added

- **Every subscription has an id of its own.** The broker sends one wire copy
  per `(connection, consumer)`, stamped with the id of whichever subscription
  matched, and the client fans it out locally to the siblings whose filter
  accepts the subject. Acks travel under the subscription's id, not the
  consumer's — the broker opens one pending per subscription, so acking under
  the wrong id left the real one outstanding until `ack_wait`.
- **Four error codes** so a rejected creation names the rule that refused it:
  `InvalidStreamFilter` (0x0207), `StreamFilterConflict` (0x0208),
  `InvalidConsumerFilter` (0x0305), `InvalidSubscriptionFilter` (0x0306).
  Clients that predate them will surface the number.

### Fixed

- **`Client::delete_consumer` retires the routes it orphaned.** It sent the
  frame and left the local routing entries in place; they sat there until
  teardown and would catch deliveries if the consumer id were recycled. The
  entries are dropped only after the broker confirms.
- **Every catalog rejection reported the wrong code.** A stream refused for
  claiming `>` came back as `StreamAlreadyExists`, a subscription refused for
  reaching outside its consumer as `InvalidLength`. Each rule now answers for
  itself, and `catalog_rules` pins the codes rather than only the refusal.
- **`chaos` and `max_inflights` benches ran again.** Both created their stream
  with `>` and had died at the first call since the rules landed, so any number
  they last reported predates it.

### Known gaps

- `delete_stream` still strands the routes of the consumers it cascades. It
  takes a name and the client keeps no name → id map, so it cannot say which
  consumers to retire.

## [0.7.1] - 2026-08-08

### Added — connection authentication

A connection authenticates **once**, in the handshake, and never again. The TCP
stream is the security boundary: once the peer is established, every later
frame on that socket is from the same peer, so nothing on the delivery path
re-checks anything. The hot path is untouched.

- **`auth` module** — `Authenticator` is an enum (`Disabled` | `Token`) with a
  single call site. A future layer (mTLS common-name, JWT, an external auth
  service) is a new variant plus a new match arm; nothing else moves. New
  evidence is a field on `Credentials`, new identity a field on `Identity`.
- **`Identity` carries no secret.** The token that proved it stays in the
  authenticator instead of being cloned onto every connection, and a future
  mTLS/JWT identity has no static token to store anyway.
- **Authorization seam, no plumbing.** The resolved identity is stored in the
  connection registry, so a per-action check is `registry.identity(conn_id)`
  inside the existing `match action` — which already holds `conn_id` and the
  registry. No signature anywhere has to change.

### Fixed — connection authentication

- **An `Auth` frame killed a connection when the broker had auth disabled.**
  `Action::Auth` had no dispatch arm, so it fell through to `Unimplemented` +
  `Err`, which the read loop treats as a malformed frame and drops the
  connection. Every token-configured client died on frame one against a broker
  that simply doesn't want a token. Now a no-op: authentication is consumed by
  the handshake, and there is deliberately no re-auth.
- **The per-user token lookup was not constant-time.** The shared-token path
  compared without an early exit; the multi-user path used `==`, which stops at
  the first differing byte and turns response latency into an oracle. Both are
  constant-time now, and the user scan no longer breaks on match — returning
  early would leak how far down the list a token sits.
- **A malformed `ARBITRO_AUTH_USERS` silently disabled authentication.** An
  entry missing its colons was dropped, and a fully unparseable value left the
  broker booting with auth off and no warning. A set-but-unusable value now
  logs an error.
- **`ARBITRO_AUTH_TOKEN=` (set but empty) enabled auth with an empty token.**
  No client sends an `Auth` frame for an empty token, so this locked everyone
  out. Empty now means unset, matching every other credential read.
- **A tokenless client's oversized first frame got `InvalidLength`, not
  `AuthRequired`.** The size gate ran before the action check. Clients treat
  `AuthRequired` as terminal and `InvalidLength` as retryable, so the wrong code
  turned a clean stop into redial noise.

## [0.7.0] - 2026-08-08

### Fixed — `arbitro-server` (delay accuracy)

Three ways a deadline could mature EARLY, all live before this. Early is the
one direction a delay must never go: it hands back a message the consumer was
promised it still owned.

- **`ack_wait` truncated to whole seconds.** `(ack_wait_ms / 1000).max(1)` —
  integer division. An `ack_wait` of 1500ms became one tick, so the broker
  auto-nacked somewhere inside the first second and redelivered a message whose
  `ack_wait` had not run out. Deadlines are absolute now; nothing rounds.
- **`nack_delay` clamped at 119 seconds, silently.** The flat wheel's ring could
  not express anything further out, so a request for ten minutes came back after
  two and the caller was never told. No ceiling now.
- **Delayed publish stamped its deadline from the cached clock.** A task
  refreshes that clock on a timer, so it reads behind, and stamping from it
  anchors the deadline in the past. A 5-second delay matured at 3.967s against a
  container that had been up for hours — the cached clock and the maturity
  check had drifted apart. Stamping now reads the clock directly and rounds up,
  matching the source the maturity check uses.

Measured `nack_delay`, before → after: 300ms 1.001s → 400ms; 1000ms 1.001s →
1.098s; 1200ms 2.002s → 1.299s; 1800ms 2.002s → 1.898s.

### Added — `arbitro-server` (hierarchical timing wheel)

- **`HierarchicalTimingWheel`** in `arbitro-common` — Kafka-shaped, driven by
  absolute time rather than a tick count. Levels stack by a factor of 64, so
  100ms resolution reaches years in roughly 9 KB, where the flat wheel's memory
  was span ÷ resolution. Two deliberate divergences from Kafka: level 0
  releases a bucket at its END, so firing lands in
  `[deadline, deadline + tick_ms]` and is never early (Kafka fires up to a tick
  early, harmless at 1ms but not for an ack timeout); and a deadline past the
  top level parks and is re-placed rather than being clamped.
- **The shard timer sleeps to the wheel's next deadline instead of ticking.**
  A shard with nothing scheduled now arms no timer at all — the old 1-second
  tick woke every shard, every second, forever. Resolution went from 1s to
  100ms while idle cost went to zero.
- **Per-stream dedup windows take elapsed wall time**, not a count of worker
  wakeups. The two wheels no longer share a cadence; dividing the wakeups would
  desynchronise the first time the timer arm lost to command traffic, which is
  routine.

### Added — `arbitro-client-tokio`
- **`ClientConfig::ack_store`** — the redelivery-dedup WAL, and the directory it
  lives in, are now declared on the normal client configuration struct, and
  plain `Client::connect` opens it. `WalConfig::new(dir)` pins an explicit path;
  `WalConfig::default()` selects the platform default: `$ARBITRO_ACKSTORE_DIR`,
  else `$XDG_STATE_HOME/arbitro/ackstore` (Linux/BSD),
  `~/Library/Application Support/arbitro/ackstore` (macOS), or
  `%LOCALAPPDATA%\arbitro\ackstore` (Windows). Never the cwd, never a temp dir
  — both silently defeat restart survival, so an unresolvable default is a hard
  error (`StoreError::NoDefaultDir`) instead.
- **`ackstore::default_dir()` / `WalConfig::resolve_dir()` / `Wal::dir()`** —
  report the resolved path (before or after opening) so it can be logged.
- **Single-writer directory lock** — `Wal::open` takes an OS advisory lock
  (`flock` on unix, exclusive share-mode open on Windows) on
  `<dir>/ackstore.lock`. A second client on the same directory now fails with
  `StoreError::Locked` instead of interleaving frames into one log, which after
  a restart misattributed records between slots and could skip real work. The
  kernel releases the lock on process exit, so a crash never wedges the store.
- **`StoreError::BadDir` / `NoDefaultDir` / `Locked`** — an unusable store
  directory now names the path and the specific problem instead of surfacing an
  opaque `io::Error`.

### Changed — `arbitro-client-tokio`
- `WalConfig::dir` is now `Option<PathBuf>` (`None` = platform default).
- A failed initial connect cancels the background tasks and closes the ack
  store — previously they leaked for the process lifetime, and with the new
  directory lock a retry loop would have hit `StoreError::Locked`.
- New unix-only dependency `libc` (for `flock`); it was already in this crate's
  graph via tokio, so no new crate is pulled in.

### Unchanged
- On-disk WAL format and store semantics. This is configuration only.
- `Client::connect` still opens no store by default; `connect_with_ackstore`
  still accepts a custom `Store` and takes precedence over `cfg.ack_store`.

## [0.6.2] - 2026-07-18

Cluster-hardening release. The Raft control plane gains transport-level mutual
TLS, authenticated peer identity, and a set of liveness/durability fixes that
close the gaps found while soak-testing multi-node restarts under chaos.

### Added
- **Cluster mTLS (D1).** Inter-node Raft traffic can run over mutual TLS behind
  the `cluster-tls` feature. Activated at runtime only when
  `ARBITRO_CLUSTER_TLS_CERT`, `ARBITRO_CLUSTER_TLS_KEY`, and
  `ARBITRO_CLUSTER_TLS_CA` are all set; otherwise the transport keeps the
  original plaintext path unchanged.
- **Peer identity binding (D2).** With `cluster-tls`, each connection's
  authenticated `PeerId` is derived from the peer certificate's SAN/CN, so a
  node can only speak for the identity its certificate authorizes.
- **Ack reliability layer.** Gated pending state, a cold tier for aged entries,
  and the `AckState` / `AckBatch` wire frames (`0x0A01`–`0x0A04`).
- **Rust client:** `pause_consumer` / `resume_consumer` on the reference client.

### Changed
- **Zero-copy proposal handoff.** `propose_command` now moves the payload into
  the Raft mailbox with `write_bytes(payload.into())`, avoiding a copy on the
  cluster metadata path.
- **Raft transport DoS hardening (D3).**
- **Client refactor** (Fable audit): buffer pool/lease, direct producers.

### Fixed
- **L13 — restarted node never rejoins.** The cluster transport now evicts dead
  peer connections on write failure, so a node that restarts is able to
  re-establish its Raft link instead of being pinned to a stale socket.
- **L10 — graceful Raft drain on shutdown.**
- **C8 — ENOSPC** on the Raft log now maps to `RaftError::Io` instead of a
  generic error.
- **SEC-8 — `fsync_policy` is now applied to the message journal** (previously
  configured but never enforced on that path).
- **Store recovery** scans the segment tail past the `.idx` sidecar so the tail
  batch is recovered after an unclean stop.
- **Delivery-loss fixes:** `WriterGone` tracking, rewind wiring, and a
  resubscribe race.
- **Client reconnect** fix.

### Dependencies
- **arbitro-kit** fan-in (`Mpsc`) wake path: fixed a store-buffering lost-wake in
  the caller-side notify gate and added a drop-guard to `Consumer::drain`. The
  production `NotifyRing` hand-off (OS-thread drain → tokio task) is also ~1.8×
  faster as a result of removing the gate's hot-line read.

[0.7.1]: https://github.com/arbitro-io/arbitro/compare/v0.7.0...v0.7.1
[0.7.0]: https://github.com/arbitro-io/arbitro/compare/v0.6.2...v0.7.0
[0.6.2]: https://github.com/arbitro-io/arbitro/compare/v0.6.1...v0.6.2
