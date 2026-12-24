# How Arbitro works, in pictures

For somebody who has never seen the code. Why it was built like this is in
[`docs/ARCHITECTURE.md`](../docs/ARCHITECTURE.md), and where it could go in
[`ROADMAP.md`](./ROADMAP.md).

## 1. The whole picture

Programs publish messages into a **stream**. Others read them through a
**consumer**, and say with an **ack** that a message is done.

```mermaid
flowchart LR
    P1[Publisher] -->|publish| C
    P2[Publisher] -->|publish| C
    subgraph B[Arbitro]
        C[Connections] --> S1[Shard 0]
        C --> S2[Shard 1]
        C --> S3[Shard ...]
    end
    S1 -->|deliver| R1[Reader]
    S2 -->|deliver| R2[Reader]
    R1 -.->|ack| C
    R2 -.->|ack| C
```

A stream lives on one **shard**, with its messages and its consumers. Shards
never talk to each other, so the work of one does not slow the others down.

## 2. Inside a shard

```mermaid
flowchart TB
    PUB[Publish] --> STORE[(Journal<br/>memory + disk)]
    PUB -->|rings| GATE{{Gate}}
    GATE -->|wakes| DRAIN[DrainWorker<br/>delivers]
    STORE -->|reads| DRAIN
    DRAIN -->|frames| OUT[Readers]
    ACK[Ack, nack, subscribe] --> CMD[CommandWorker<br/>keeps the accounts]
    DRAIN -->|what was given| CMD
    CMD -->|what to give again| DRAIN
```

Two tasks, and each owns what it changes. One delivers, the other keeps the
accounts of what is given and not finished. A publish waits for neither: it
writes to the journal, rings the Gate, and is answered.

## 3. The life of a message

```mermaid
sequenceDiagram
    participant P as Publisher
    participant A as Arbitro
    participant D as Journal
    participant R as Reader
    P->>A: publish orders.created
    A->>D: store it
    D-->>A: number 42
    A-->>P: confirmed, it is number 42
    A->>R: deliver 42
    Note over R: does the work
    R->>A: ack 42
    A->>A: done, there is room for one more
```

`confirmed` means that it is stored. With `ARBITRO_FSYNC_POLICY=every` it also
means that it is on the disk, whatever happens to the power.

## 4. When the reader does not finish

```mermaid
stateDiagram-v2
    [*] --> Stored: publish
    Stored --> InFlight: delivered
    InFlight --> Done: ack
    InFlight --> Waiting: nack with a delay
    InFlight --> Stored: not finished
    Waiting --> Stored: the delay is over
    Done --> [*]
```

`not finished` is a nack, a connection that is gone, or an ack that did not come
within `ack_wait`. Nothing is lost because a reader dies: the message goes to another one, or waits.
That is why a message can come twice, and a handler has to bear that.

## 5. Shared work, or a copy for everybody

```mermaid
flowchart LR
    subgraph Q[Queue: they share the work]
        M1[1 2 3 4] --> W1[Worker A<br/>1 3]
        M1 --> W2[Worker B<br/>2 4]
    end
    subgraph F[Fanout: each gets everything]
        M2[1 2 3 4] --> X1[Billing<br/>1 2 3 4]
        M2 --> X2[Audit<br/>1 2 3 4]
    end
```

## 6. One customer does not block the others

This is what Arbitro is for. `max_subject_inflight` limits how many messages of
**one subject** are being worked on at once. Here the limit is 1 per customer:

```mermaid
flowchart LR
    subgraph J[In the stream]
        A1[ana 1]
        A2[ana 2]
        A3[ana 3]
        B1[beto 1]
    end
    A1 -->|now| W[Workers]
    B1 -->|now| W
    A2 -.->|when ana 1 is acked| W
    A3 -.->|when ana 2 is acked| W
```

Ana sent three and Beto one. Beto does not wait for Ana. One rule with a
wildcard covers every customer, also those that do not exist yet.

`max_inflight` is the limit of a whole consumer: 1000 if you do not set it.

## 7. Services: ask and get an answer

```mermaid
sequenceDiagram
    participant C as Caller
    participant A as Arbitro
    participant S as One instance of the service
    C->>A: request payments.charge
    A->>S: deliver, with the address for the answer
    S->>A: answer
    A->>C: answer
    S->>A: ack
```

If the instance dies before it answers, another one gets the request. If the
handler fails again and again, the caller only sees a timeout today: see the
[roadmap](./ROADMAP.md).

## 8. What a cluster does today

```mermaid
flowchart TB
    subgraph N1[Node 1, leader]
        K1[Streams and consumers]
        M1[(Its messages)]
    end
    subgraph N2[Node 2]
        K2[Streams and consumers]
        M2[(Its messages)]
    end
    subgraph N3[Node 3]
        K3[Streams and consumers]
        M3[(Its messages)]
    end
    K1 <-->|Raft| K2
    K1 <-->|Raft| K3
```

The nodes agree on which streams and consumers exist. **Messages are not
copied**: each one stays on the node that took it, and is out of reach while that
node is down. For production, run one node with a good disk and backups.
