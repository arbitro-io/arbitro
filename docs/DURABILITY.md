# Durability Guarantees

The broker writes to `ARBITRO_DATA_DIR`, `./data` if it is not set. What survives
depends on `ARBITRO_FSYNC_POLICY`.

| `ARBITRO_FSYNC_POLICY` | Broker restart or crash | Power loss or kernel crash |
|---|---|---|
| `none` (default) | everything the broker confirmed is kept | the last writes may be lost |
| `every` | everything the broker confirmed is kept | everything the broker confirmed is kept |

Only a program that embeds the broker can run it without a directory
(`Config::data_dir`). Everything is in memory then, and gone when it ends.

With `none` the broker answers once the write reached the operating system;
with `every`, once it reached the disk. `every` costs one disk sync per
publish frame, so publish in batches when you use it.

## What is written

- **Metadata**: streams, consumers and consumer positions, in the command log.
  One CRC32 per record.
- **Messages**: one journal per shard, in 64 MB segments. One CRC32 per record.
  A full segment is synced in the background, whatever the policy.
- **Delayed messages**: their own journal, until they mature.

A record cut in half by a crash is dropped when the broker starts; the ones
before it are kept. If the metadata log or a journal cannot be read at all, the
broker refuses to start: it does not come up empty and accept publishes. Neither
does it start when the record of a stream or a consumer is broken and others
follow: those would get the messages and the progress of the one before them.
[Restore](./BACKUP.md#restore) a backup then.

## What the broker deletes

| Stream setting | Effect |
|---|---|
| `max_msgs`, `max_bytes` with discard `old` (default) | a publish drops the oldest messages of that stream until it fits |
| `max_msgs`, `max_bytes` with discard `new` | a publish that does not fit is refused with `StreamFull` |
| `max_age_secs` | an expired message is not delivered, and is dropped within seconds |
| retention `work_queue` | an acked message is deleted |
| retention `interest` | nothing yet: the same as `limits`, with a warning in the log |

`max_bytes` counts subject and payload. A message larger than `max_bytes` is
refused. Purging or deleting a stream takes effect at once and survives a
restart; the disk space comes back when the whole segment is dead.

How far a consumer got is saved every 500 ms and on a clean shutdown, with the
messages before that point that were never acked. After a restart those are
delivered again and the acked ones are not. Two exceptions: after a crash, what
was acked in the last half second; and with more than 1,024 messages left
unacked, what was acked after the first 1,024 of them.

## Delivery

| Ack policy | Guarantee |
|---|---|
| `none` | at most once |
| `explicit` | at least once: delivered again after `ack_wait` until it is acked |

A handler must tolerate seeing a message twice. To make a *publish* safe to
retry, give the stream an idempotency window and send a `msg_id`: a duplicate
within the window is refused with `IdempotencyDuplicate`, also after a restart.
A refused publish does not use up its id.

## Production

1. Set `ARBITRO_DATA_DIR`, on a disk that outlives the container.
2. Choose `ARBITRO_FSYNC_POLICY=every` if a power loss may not cost messages.
3. Give every stream a limit. Without one it grows until memory or disk is full.
   With a full disk publishes are refused with `InternalError`; what is stored is
   still delivered.
4. Run it under a supervisor (systemd, Kubernetes) that restarts it.

Backups are described in [BACKUP.md](BACKUP.md).
