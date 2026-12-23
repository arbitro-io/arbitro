# Backup and restore

Everything the broker keeps is under `ARBITRO_DATA_DIR`:

```
<data_dir>/
├── shards.toml                  # number of shards the data was written with
├── metadata.log                 # streams, consumers and consumer positions
├── delayed.log                  # delayed messages that are not due yet
└── shards/<N>/                  # one directory per shard
    ├── stream_lifecycle.bin     # at which seq each stream was created
    ├── <first seq>.log          # up to 64 MB of messages
    ├── <first seq>.idx          # its index, once the segment is closed
    └── <first seq>.tombstones   # messages deleted after that
```

TLS certificates and the broker's environment are not in there. Back them up
separately.

## With the broker stopped

The exact state, nothing missing:

```bash
systemctl stop arbitro            # SIGTERM; it closes its files and exits
tar -czSf arbitro-$(date +%F).tar.gz -C "$ARBITRO_DATA_DIR" .
systemctl start arbitro
```

## With the broker running

The same `tar` works on a live broker. The copy is what a power cut at that
moment would leave, and the broker starts from it the same way:

- The last messages, and a record cut in half, may be missing.
- Consumers get again what they acked shortly before the copy. A consumer
  position that is ahead of the copied messages does no harm: the broker goes
  on numbering after it.
- `tar` may report that a file was removed or changed while it was read, and
  exit with 1. A removed segment held only messages nobody needed any more.

A snapshot of the volume (LVM, ZFS, a cloud disk) copies everything at the same
moment and avoids the last point.

## Restore

```bash
systemctl stop arbitro
mv "$ARBITRO_DATA_DIR" "$ARBITRO_DATA_DIR.old"
mkdir "$ARBITRO_DATA_DIR"
tar -xzf arbitro-2026-05-17.tar.gz -C "$ARBITRO_DATA_DIR"
systemctl start arbitro
```

The log then says what came back:

```
INFO arbitro_server::server: broker state ready streams=4 consumers=12 messages=18302 bytes=4823104
```

A stream lives on the shard its id falls on, so the number of shards cannot
change: if it is not the one in `shards.toml`, the broker refuses to start. Set
`ARBITRO_SHARDS` to the recorded number.

Try a restore before you need one.
