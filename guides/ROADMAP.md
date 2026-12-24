# Roadmap: a proposal

Written on 2026-12-24, with 0.9.0. It is a proposal, not a promise: nothing here
has a date, and only step 1 is small. What is missing today, item by item, is in
[`TODO.md`](../TODO.md), and what was measured in
[`OPTIMIZATION.md`](../OPTIMIZATION.md).

## Where it should get to

**The broker for work that belongs to many customers.** Every broker moves
messages. Few let you say, in one rule, that no customer may take the place of
another. Arbitro already does that with `max_subject_inflight`. Each step either
makes that safer to rely on, or takes it further.

```mermaid
flowchart LR
    N[0.9 today<br/>one solid node] --> A[Step 1<br/>no failure is silent]
    A --> B[Step 2<br/>easy to run]
    B --> C[Step 3<br/>shares nothing]
    C --> D[Step 4<br/>survives a machine]
    D --> E[1.0<br/>a protocol that stays]
    A -.-> F[Bet<br/>fair by customer]
```

## Step 1: no failure is silent

The next version. Both change what goes over the wire, so do them together and all
four clients change once.

| What | Today | Finished when |
|---|---|---|
| **Dead letters in the broker** | A message that always fails is delivered for ever, with a warning in the log | After `max_nack` it is in a stream you can read, with the reason, and can be sent back |
| **A service says that it failed** | The caller waits for the timeout | The caller gets the error of the handler |

## Step 2: easy to run

| What | Why | Finished when |
|---|---|---|
| Metrics per consumer | `/metrics` counts per shard. It does not say which consumer is behind | How far behind each one is, and an alert ready to copy |
| One sync for several publishers | With `fsync = every` each single publish waits for the disk alone, about 1.3 ms | Several connections share a sync, measured before and after |
| Several addresses in a client | A client knows one | It goes to the next one when it reconnects. Step 4 needs this |
| The version is checked in the hello | A client sends it and the broker does not look at it | An old client and a new broker understand each other, or say clearly why not. CI tries both |

## Step 3: a shard shares nothing

Today the connections and the two tasks of a shard share its store and a few
counters. One owner for each shard is the plan, and
`refactor/shard-owns-its-domains` has a first version of it. It is from August and
104 commits behind.

- **Bring over what was measured there, not the branch.** Too much changed since.
- **It comes before step 4**, because the replication of a shard is simple when
  the shard has one owner, and would have to be written again if it came first.
- **Finished when** the numbers in [`BENCHMARKS.md`](../docs/BENCHMARKS.md) are
  not worse with one connection and better with sixteen. If they are not, the
  reason to do it is gone.

## Step 4: a message survives the loss of a machine

The largest one, and the one that decides who can use Arbitro.

- **What**: a message is confirmed when most of the nodes have it.
- **What exists**: Raft elects a leader and agrees on streams and consumers.
  `arbitro-raft` can run many groups in one process, but the broker uses one.
- **To decide first**: one Raft group for each shard or for each stream. A shard
  already has one journal for all its streams, so one group for each shard looks
  cheaper. That is an opinion until somebody measures it.
- **Finished when** the bench `chaos_cluster` passes without being changed. It
  kills the leader with unread messages, and fails today.

## 1.0: a protocol that stays

Not more features. What is written for 1.0 works with every 1.x.

- One last change of the protocol, with the items under "Only with a new version"
  in `TODO.md`.
- The Rust client on crates.io.
- An upgrade from the version before, tried in CI with data on the disk.
- The warning "In Development" leaves the README.

## The bet: fair by customer

What would make somebody choose Arbitro over a larger one. Each builds on the
credit per subject that exists, and none waits for the cluster.

| Idea | Example |
|---|---|
| **Rate per subject** | 80 messages a second for each phone number, whatever the number of workers |
| **Turns between customers** | One with a million messages waiting does not make the one with three wait |
| **Priority** | `orders.premium.*` first, and the rest still moves |

Rate per subject first: many APIs have such a limit, and today every worker has to
count for itself.

## Doors to open later

Only if somebody asks for one:

- **MQTT**, for devices.
- **The last value of each subject**, as a small key-value store on a stream.
- **A page to look at**: streams, consumers, who is behind, dead letters.

## What not to do

- **Workflows inside the broker.** They work in the clients, on what the broker
  already offers.
- **More speed for one connection.** It publishes more than a million messages a
  second. Nobody is waiting for that number.
- **A new language** before the four clients have steps 1 and 2.

## Order, and what depends on what

1. Steps 1 and 2 stand alone. Start there.
2. The bet can go next to them.
3. Step 3 before step 4, and step 4 before 1.0.
