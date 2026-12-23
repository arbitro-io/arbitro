use super::*;
use crate::store::{EntryRef, Store};

fn make_entry<'a>(subject: &'a [u8], payload: &'a [u8]) -> EntryRef<'a> {
    EntryRef {
        stream_id: 0,
        subject,
        payload,
        flags: 0,
        deliver_at_ms: 0,
    }
}

#[test]
fn append_and_get() {
    let dir = tempfile::tempdir().unwrap();
    let mut store = TolerantStore::new(dir.path().join("store"));
    store.init().unwrap();

    let seq = store
        .append(make_entry(b"orders.created", b"{\"id\":1}"), 1000)
        .unwrap();
    assert_eq!(seq, 1);

    let mut found = false;
    let ok = store
        .get(1, &mut |entry| {
            assert_eq!(entry.seq, 1);
            assert_eq!(entry.subject, b"orders.created");
            assert_eq!(entry.payload, b"{\"id\":1}");
            assert_eq!(entry.timestamp, 1000);
            found = true;
        })
        .unwrap();
    assert!(ok);
    assert!(found);

    // Not found returns false
    let ok = store
        .get(999, &mut |_| panic!("should not be called"))
        .unwrap();
    assert!(!ok);
}

#[test]
fn append_batch_and_for_each() {
    let dir = tempfile::tempdir().unwrap();
    let mut store = TolerantStore::new(dir.path().join("store"));
    store.init().unwrap();

    let entries = [
        make_entry(b"a", b"1"),
        make_entry(b"b", b"2"),
        make_entry(b"c", b"3"),
        make_entry(b"d", b"4"),
        make_entry(b"e", b"5"),
    ];
    let first = store.append_batch(&entries, 100).unwrap();
    assert_eq!(first, 1);
    assert_eq!(store.info().messages, 5);

    let mut count = 0u32;
    let mut seqs = Vec::new();
    store
        .for_each(1, 6, &mut |entry| {
            seqs.push(entry.seq);
            count += 1;
        })
        .unwrap();
    assert_eq!(count, 5);
    assert_eq!(seqs, vec![1, 2, 3, 4, 5]);
}

/// Large batch — exercises the fast path that pre-checks the total
/// size once, reserves `index` capacity, and calls
/// `append_no_rotate` per entry. Verifies seq monotonicity,
/// payload fidelity, and that no entries are dropped or
/// duplicated when the optimised loop runs at scale.
#[test]
fn append_batch_large_fast_path() {
    let dir = tempfile::tempdir().unwrap();
    let mut store = TolerantStore::new(dir.path().join("store"));
    store.init().unwrap();

    const N: usize = 1_000;
    // Build owned buffers so the EntryRef borrows live the whole call.
    let subjects: Vec<Vec<u8>> = (0..N)
        .map(|i| format!("subj.{i:04}").into_bytes())
        .collect();
    let payloads: Vec<Vec<u8>> = (0..N)
        .map(|i| format!("payload-{i}").into_bytes())
        .collect();
    let entries: Vec<EntryRef<'_>> = (0..N)
        .map(|i| make_entry(&subjects[i], &payloads[i]))
        .collect();

    let first = store.append_batch(&entries, 42).unwrap();
    assert_eq!(first, 1, "first seq of the batch must be 1 on fresh store");
    assert_eq!(store.info().messages, N as u64);

    // Read every entry by sequence and verify payload roundtrip.
    for i in 0..N {
        let seq = (i + 1) as u64;
        let mut got_subject = Vec::new();
        let mut got_payload = Vec::new();
        let mut got_seq = 0u64;
        let ok = store
            .get(seq, &mut |entry| {
                got_seq = entry.seq;
                got_subject = entry.subject.to_vec();
                got_payload = entry.payload.to_vec();
            })
            .unwrap();
        assert!(ok, "entry seq={seq} must be present");
        assert_eq!(got_seq, seq, "stored seq must match expected");
        assert_eq!(
            &got_subject, &subjects[i],
            "subject roundtrip mismatch at i={i}"
        );
        assert_eq!(
            &got_payload, &payloads[i],
            "payload roundtrip mismatch at i={i}"
        );
    }
}

/// Multiple consecutive batches — proves that `index.reserve` does
/// not corrupt state across calls (the Vec keeps its capacity
/// hint, subsequent batches still allocate correctly), and that
/// seq numbering continues monotonically across batch boundaries.
#[test]
fn append_batch_multiple_calls_preserve_monotonicity() {
    let dir = tempfile::tempdir().unwrap();
    let mut store = TolerantStore::new(dir.path().join("store"));
    store.init().unwrap();

    // 3 batches of 50 entries each, with content distinguishable
    // by batch index so a misordering would show up.
    let mut next_expected_first = 1u64;
    for batch_idx in 0..3u32 {
        let subjects: Vec<Vec<u8>> = (0..50)
            .map(|i| format!("b{batch_idx}.{i:02}").into_bytes())
            .collect();
        let payloads: Vec<Vec<u8>> = (0..50)
            .map(|i| format!("v{batch_idx}-{i}").into_bytes())
            .collect();
        let entries: Vec<EntryRef<'_>> = (0..50)
            .map(|i| make_entry(&subjects[i], &payloads[i]))
            .collect();
        let first = store
            .append_batch(&entries, 100 + batch_idx as u64)
            .unwrap();
        assert_eq!(
            first, next_expected_first,
            "batch {batch_idx}: first seq must continue from previous batch",
        );
        next_expected_first += 50;
    }
    assert_eq!(store.info().messages, 150);

    // Sanity: walk all 150 entries in order, no gaps, no dups.
    let mut seqs = Vec::with_capacity(150);
    store
        .for_each(1, 151, &mut |entry| seqs.push(entry.seq))
        .unwrap();
    let expected: Vec<u64> = (1..=150).collect();
    assert_eq!(
        seqs, expected,
        "150 entries across 3 batches must be 1..=150 in order"
    );
}

/// Empty batch — must be a no-op that doesn't corrupt seq state
/// or touch the index. Defends the fast-path's `if empty → early
/// return` guard.
#[test]
fn append_batch_empty_is_noop() {
    let dir = tempfile::tempdir().unwrap();
    let mut store = TolerantStore::new(dir.path().join("store"));
    store.init().unwrap();

    // Pre-seed with one entry so the store has state to corrupt.
    store.append(make_entry(b"seed", b"before"), 1).unwrap();
    assert_eq!(store.info().messages, 1);

    // Empty batch must NOT advance next_seq or touch the index.
    let first = store.append_batch(&[], 999).unwrap();
    assert_eq!(first, 2, "empty batch returns next_seq, not 0");
    assert_eq!(
        store.info().messages,
        1,
        "empty batch must not change message count"
    );

    // Subsequent append still works and gets seq=2 (proves
    // `next_seq` wasn't perturbed).
    let seq = store.append(make_entry(b"after", b"value"), 2).unwrap();
    assert_eq!(seq, 2);
}

#[test]
fn info_tracks_messages_and_bytes() {
    let dir = tempfile::tempdir().unwrap();
    let mut store = TolerantStore::new(dir.path().join("store"));
    store.init().unwrap();

    // "ab" + "cd" = 4 bytes
    store.append(make_entry(b"ab", b"cd"), 0).unwrap();
    // "ef" + "ghij" = 6 bytes
    store.append(make_entry(b"ef", b"ghij"), 0).unwrap();
    // "x" + "y" = 2 bytes
    store.append(make_entry(b"x", b"y"), 0).unwrap();

    let info = store.info();
    assert_eq!(info.messages, 3);
    assert_eq!(info.bytes, 12); // 4 + 6 + 2
    assert_eq!(info.first_seq, 1);
    assert_eq!(info.last_seq, 3);
}

#[test]
fn shutdown_and_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("store");

    // Write 3 entries and shut down
    {
        let mut store = TolerantStore::new(path.clone());
        store.init().unwrap();
        store
            .append(make_entry(b"subj.a", b"payload1"), 10)
            .unwrap();
        store
            .append(make_entry(b"subj.b", b"payload2"), 20)
            .unwrap();
        store
            .append(make_entry(b"subj.c", b"payload3"), 30)
            .unwrap();
        store.shutdown().unwrap();
    }

    // Reopen and verify recovery
    {
        let mut store = TolerantStore::new(path);
        store.init().unwrap();

        let info = store.info();
        assert_eq!(info.messages, 3);

        let mut found_subjects = Vec::new();
        store
            .for_each(1, 4, &mut |entry| {
                found_subjects.push(entry.subject.to_vec());
            })
            .unwrap();
        assert_eq!(found_subjects.len(), 3);
        assert_eq!(found_subjects[0], b"subj.a");
        assert_eq!(found_subjects[1], b"subj.b");
        assert_eq!(found_subjects[2], b"subj.c");

        // Verify individual get works
        let mut ok = false;
        store
            .get(2, &mut |entry| {
                assert_eq!(entry.subject, b"subj.b");
                assert_eq!(entry.payload, b"payload2");
                assert_eq!(entry.timestamp, 20);
                ok = true;
            })
            .unwrap();
        assert!(ok);
    }
}

#[test]
fn many_appends_info_and_for_each() {
    // Verifies correctness with many small appends (not large enough to
    // trigger 64MB rotation, but exercises the hot path thoroughly).
    let dir = tempfile::tempdir().unwrap();
    let mut store = TolerantStore::new(dir.path().join("store"));
    store.init().unwrap();

    let count = 1000u64;
    let mut expected_bytes = 0u64;
    for i in 0..count {
        let payload = format!("payload-{i}");
        store
            .append(make_entry(b"test.subject", payload.as_bytes()), i)
            .unwrap();
        expected_bytes += b"test.subject".len() as u64 + payload.len() as u64;
    }

    let info = store.info();
    assert_eq!(info.messages, count);
    assert_eq!(info.bytes, expected_bytes);
    assert_eq!(info.first_seq, 1);
    assert_eq!(info.last_seq, count);

    // Verify for_each over the full range
    let mut seen = 0u64;
    store
        .for_each(1, count + 1, &mut |entry| {
            assert_eq!(entry.subject, b"test.subject");
            seen += 1;
        })
        .unwrap();
    assert_eq!(seen, count);
}

#[test]
fn purge_clears_all() {
    let dir = tempfile::tempdir().unwrap();
    let mut store = TolerantStore::new(dir.path().join("store"));
    store.init().unwrap();

    for i in 0..5u8 {
        store.append(make_entry(b"x", &[i]), 0).unwrap();
    }
    assert_eq!(store.info().messages, 5);

    let deleted = store.purge();
    assert_eq!(deleted, 5);
    assert_eq!(store.info().messages, 0);
    assert_eq!(store.info().bytes, 0);
}

#[test]
fn crash_recovery_truncated_segment() {
    let dir = tempfile::tempdir().unwrap();
    let store_path = dir.path().join("store");
    std::fs::create_dir_all(&store_path).unwrap();

    // Manually write a segment file with 2 valid entries + garbage at the end
    let seg_path = segment::log_path(&store_path, 1);
    {
        use std::io::Write;
        let mut file = std::fs::File::create(&seg_path).unwrap();

        // Entry 1: subject="a", payload="bb", seq=1, ts=100
        let subj = b"a";
        let payload = b"bb";
        let mut header = [0u8; HEADER_SIZE];
        header[0] = MAGIC;
        header[1..3].copy_from_slice(&(subj.len() as u16).to_le_bytes());
        header[3..7].copy_from_slice(&(payload.len() as u32).to_le_bytes());
        header[7..15].copy_from_slice(&100u64.to_le_bytes());
        header[15..23].copy_from_slice(&1u64.to_le_bytes());
        header[23..27].copy_from_slice(&0u32.to_le_bytes());
        header[27] = 0;
        file.write_all(&header).unwrap();
        file.write_all(subj).unwrap();
        file.write_all(payload).unwrap();
        // B5: trailing CRC32 over [header || subject || payload].
        let mut h1 = crc32fast::Hasher::new();
        h1.update(&header);
        h1.update(subj);
        h1.update(payload);
        file.write_all(&h1.finalize().to_le_bytes()).unwrap();

        // Entry 2: subject="c", payload="dd", seq=2, ts=200
        let subj2 = b"c";
        let payload2 = b"dd";
        header[0] = MAGIC;
        header[1..3].copy_from_slice(&(subj2.len() as u16).to_le_bytes());
        header[3..7].copy_from_slice(&(payload2.len() as u32).to_le_bytes());
        header[7..15].copy_from_slice(&200u64.to_le_bytes());
        header[15..23].copy_from_slice(&2u64.to_le_bytes());
        header[23..27].copy_from_slice(&0u32.to_le_bytes());
        header[27] = 0;
        file.write_all(&header).unwrap();
        file.write_all(subj2).unwrap();
        file.write_all(payload2).unwrap();
        let mut h2 = crc32fast::Hasher::new();
        h2.update(&header);
        h2.update(subj2);
        h2.update(payload2);
        file.write_all(&h2.finalize().to_le_bytes()).unwrap();

        // Garbage bytes (no MAGIC prefix) simulating crash mid-write
        file.write_all(&[0x00, 0x01, 0x02, 0xFF, 0xFE]).unwrap();
    }

    // Open the store — it should recover only the 2 valid entries
    let mut store = TolerantStore::new(store_path);
    store.init().unwrap();

    let info = store.info();
    assert_eq!(info.messages, 2);

    let mut found = false;
    store
        .get(1, &mut |entry| {
            assert_eq!(entry.subject, b"a");
            assert_eq!(entry.payload, b"bb");
            assert_eq!(entry.timestamp, 100);
            found = true;
        })
        .unwrap();
    assert!(found);

    found = false;
    store
        .get(2, &mut |entry| {
            assert_eq!(entry.subject, b"c");
            assert_eq!(entry.payload, b"dd");
            assert_eq!(entry.timestamp, 200);
            found = true;
        })
        .unwrap();
    assert!(found);
}

/// **B5 regression**: a record whose payload bytes were silently
/// flipped in the segment file must be rejected on recovery; the
/// CRC32 trailer is the only thing keeping the drain from slicing
/// the mmap with bad lengths.
#[test]
fn b5_corrupt_record_is_rejected_on_recovery() {
    use std::io::{Seek, SeekFrom, Write};

    let dir = tempfile::tempdir().unwrap();
    let store_path = dir.path().join("store");
    std::fs::create_dir_all(&store_path).unwrap();

    // First write two valid entries via the store API.
    {
        let mut store = TolerantStore::new(store_path.clone());
        store.init().unwrap();
        store
            .append(
                EntryRef {
                    subject: b"good",
                    payload: b"first",
                    stream_id: 0,
                    flags: 0,
                    deliver_at_ms: 0,
                },
                1_000,
            )
            .unwrap();
        store
            .append(
                EntryRef {
                    subject: b"good",
                    payload: b"second",
                    stream_id: 0,
                    flags: 0,
                    deliver_at_ms: 0,
                },
                2_000,
            )
            .unwrap();
        store.shutdown().unwrap();
    }

    // Find the sealed segment file and corrupt one payload byte
    // inside the SECOND record. The trailing CRC must catch it.
    let seg_path = std::fs::read_dir(&store_path)
        .unwrap()
        .filter_map(|e| e.ok())
        .map(|e| e.path())
        .find(|p| p.extension().is_some_and(|x| x == "log"))
        .expect("sealed segment");
    {
        let mut file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&seg_path)
            .unwrap();
        // Each record = 28 hdr + 4 subj + N payload + 4 crc.
        // First record body = 5 payload → first record total = 41 B.
        // Second record body = 6 payload → starts at offset 41,
        // header 28, subject 4 ("good"), payload starts at 41+32 = 73.
        let payload_off = 41 + 28 + 4;
        file.seek(SeekFrom::Start(payload_off as u64)).unwrap();
        file.write_all(b"X").unwrap(); // flip first byte of payload
    }

    // Delete the .idx sidecar so recovery falls back to the CRC scan
    // path instead of trusting the pre-corruption index.
    for entry in std::fs::read_dir(&store_path).unwrap().flatten() {
        if entry.path().extension().is_some_and(|x| x == "idx") {
            std::fs::remove_file(entry.path()).unwrap();
        }
    }

    // Reopen: recovery must stop at the corrupt second entry and
    // load only the first one. The drain index must therefore have
    // exactly one entry; without the CRC check the drain would
    // crash or hand a partial entry to subscribers.
    let mut store = TolerantStore::new(store_path);
    store.init().unwrap();
    let info = store.info();
    assert_eq!(
        info.messages, 1,
        "CRC failure on entry 2 should drop it from the recovered set",
    );
}

#[test]
fn read_range_basic() {
    let dir = tempfile::tempdir().unwrap();
    let mut store = TolerantStore::new(dir.path().join("store"));
    store.init().unwrap();

    let entries = [
        make_entry(b"a", b"1"),
        make_entry(b"b", b"2"),
        make_entry(b"c", b"3"),
        make_entry(b"d", b"4"),
        make_entry(b"e", b"5"),
    ];
    store.append_batch(&entries, 100).unwrap();

    // Full range
    let range = store.read_range(1, 6).unwrap();
    assert_eq!(range.len(), 5);
    assert_eq!(range[0].subject, b"a");
    assert_eq!(range[0].payload, b"1");
    assert_eq!(range[0].seq, 1);
    assert_eq!(range[4].subject, b"e");
    assert_eq!(range[4].seq, 5);

    // Partial range
    let range = store.read_range(2, 4).unwrap();
    assert_eq!(range.len(), 2);
    assert_eq!(range[0].subject, b"b");
    assert_eq!(range[1].subject, b"c");

    // Empty range
    let range = store.read_range(10, 20).unwrap();
    assert!(range.is_empty());
}

#[test]
fn read_range_after_recovery() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("store");

    {
        let mut store = TolerantStore::new(path.clone());
        store.init().unwrap();
        store.append(make_entry(b"subj.a", b"p1"), 10).unwrap();
        store.append(make_entry(b"subj.b", b"p2"), 20).unwrap();
        store.append(make_entry(b"subj.c", b"p3"), 30).unwrap();
        store.shutdown().unwrap();
    }

    {
        let mut store = TolerantStore::new(path);
        store.init().unwrap();

        let range = store.read_range(1, 4).unwrap();
        assert_eq!(range.len(), 3);
        assert_eq!(range[0].subject, b"subj.a");
        assert_eq!(range[0].payload, b"p1");
        assert_eq!(range[1].subject, b"subj.b");
        assert_eq!(range[2].subject, b"subj.c");
        assert_eq!(range[2].timestamp, 30);
    }
}

#[test]
fn empty_store_init() {
    let dir = tempfile::tempdir().unwrap();
    let mut store = TolerantStore::new(dir.path().join("empty_store"));
    store.init().unwrap();

    let info = store.info();
    assert_eq!(info.messages, 0);
    assert_eq!(info.bytes, 0);
    assert_eq!(info.first_seq, 1);

    // get on empty store returns false
    let ok = store
        .get(1, &mut |_| panic!("should not be called"))
        .unwrap();
    assert!(!ok);
}

#[test]
fn stream_usage_is_per_stream_and_survives_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("usage");
    let entry = |stream_id| EntryRef {
        subject: b"s",
        payload: b"pp",
        stream_id,
        flags: 0,
        deliver_at_ms: 0,
    };
    {
        let mut store = TolerantStore::new(path.clone());
        store.init().unwrap();
        for stream in [1, 1, 1, 2, 2] {
            store.append(entry(stream), 0).unwrap();
        }
        assert!(store.tombstone_at(1));
        assert_eq!(store.stream_usage(1), crate::StreamUsage { messages: 2, bytes: 6 });
        assert_eq!(store.stream_usage(2), crate::StreamUsage { messages: 2, bytes: 6 });
        store.shutdown().unwrap();
    }
    let mut store = TolerantStore::new(path);
    store.init().unwrap();
    assert_eq!(store.stream_usage(1).messages, 2, "a tombstone came back live after restart");
    assert_eq!(store.stream_usage(2).messages, 2);
    assert_eq!(store.tombstone_stream(2), 2);
    assert_eq!(store.stream_usage(2), crate::StreamUsage::default());
}

/// After a restart every old segment is sealed, so its tombstones live in
/// the sidecar. They must read as dead, not only count as dead.
#[test]
fn a_purge_of_a_sealed_segment_survives_the_next_restart() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("sealed_purge");
    let open = || {
        let mut store = TolerantStore::new(path.clone());
        store.init().unwrap();
        store
    };
    let mut store = open();
    for _ in 0..3 {
        store.append(make_entry(b"s", b"v"), 0).unwrap();
    }
    store.shutdown().unwrap();
    assert_eq!(open().tombstone_stream(0), 3);

    let mut live = Vec::new();
    open()
        .for_each(1, 4, &mut |e| {
            if e.flags & crate::store::flags::TOMBSTONE == 0 {
                live.push(e.seq);
            }
        })
        .unwrap();
    assert!(live.is_empty(), "purged messages came back: {live:?}");
}

/// Cursors and ack floors outlive the messages: a seq used twice is a
/// message every consumer has already moved past.
#[test]
fn a_seq_is_never_reused_after_an_empty_restart() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("empty");
    let mut store = TolerantStore::new(path.clone());
    store.init().unwrap();
    for _ in 0..3 {
        store.append(make_entry(b"s", b"v"), 0).unwrap();
    }
    store.purge();
    store.shutdown().unwrap();

    let mut store = TolerantStore::new(path);
    store.init().unwrap();
    assert_eq!(store.append(make_entry(b"s", b"v"), 0).unwrap(), 4);
    assert_eq!(store.info().first_seq, 4);
    assert!(store.tombstone_at(4));
    assert_eq!(store.info().messages, 0);
}

/// Crash with the first record torn and the second whole: the segment is
/// written again from the start, and the old second must not come back.
#[test]
fn a_reused_segment_starts_empty() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("reused");
    let crash_after = |appends: usize| {
        let mut store = TolerantStore::new(path.clone());
        store.init().unwrap();
        for _ in 0..appends {
            store.append(make_entry(b"s", b"v"), 0).unwrap();
        }
        store.info().messages
    };
    assert_eq!(crash_after(2), 2);
    let log = segment::log_path(&path, 1);
    let mut bytes = fs::read(&log).unwrap();
    bytes[HEADER_SIZE] ^= 0xFF;
    fs::write(&log, &bytes).unwrap();

    assert_eq!(crash_after(1), 1);
    assert_eq!(crash_after(0), 1, "a record from before the crash is back");
}

/// `every` promises one disk sync for a publish frame, not for a message.
#[test]
fn a_batch_is_flushed_once() {
    let dir = tempfile::tempdir().unwrap();
    let mut store = TolerantStore::new(dir.path().join("flush"));
    store.set_fsync_policy(FsyncPolicy::EveryNWrites(10));
    store.init().unwrap();
    store.append_batch(&[make_entry(b"s", b"v"); 25], 0).unwrap();
    assert_eq!(store.writes_since_flush, 0, "flushed before the batch was complete");
}

/// A write to a page that the disk has no room for kills the process. Here the
/// file is cut under its mapping, which does the same.
#[cfg(target_os = "linux")]
#[test]
fn a_full_disk_refuses_a_message_and_takes_the_next_one_when_there_is_room() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("full");
    let mut store = TolerantStore::new(path.clone());
    store.init().unwrap();
    let log = fs::OpenOptions::new().write(true).open(segment::log_path(&path, 1)).unwrap();

    log.set_len(0).unwrap();
    let full = StoreError::Io(std::io::ErrorKind::StorageFull);
    assert_eq!(store.append(make_entry(b"s", b"one"), 0), Err(full));
    assert_eq!(store.append_batch(&[make_entry(b"s", b"two"); 3], 0), Err(full));
    assert_eq!(store.info().messages, 0);
    assert!(store.disk_full);

    log.set_len(DEFAULT_SEGMENT_BYTES).unwrap();
    let seq = store.append(make_entry(b"s", b"three"), 0).unwrap();
    assert!(!store.disk_full);
    assert_eq!(store.read(seq).unwrap().unwrap().payload, b"three");
}

/// Full segments are finished in the background. Whatever happens meanwhile,
/// the files left are those of the segments that still hold something.
#[test]
fn segments_that_die_while_they_are_sealed_leave_nothing_behind() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("sealing");
    let mut store = TolerantStore::with_segment_bytes(path.clone(), 4096);
    store.init().unwrap();
    for _ in 0..50 {
        let first = store.append_batch(&[make_entry(b"s", &[7; 100]); 40], 0).unwrap();
        let seqs: Vec<u64> = (first..first + 40).collect();
        assert_eq!(store.tombstone(&seqs), 40);
        store.reclaim();
    }
    store.append(make_entry(b"s", b"last"), 0).unwrap();
    store.shutdown().unwrap();
    store.reclaim();
    let mut files: Vec<_> = fs::read_dir(&path).unwrap().map(|f| f.unwrap().path()).collect();
    files.sort();
    let kinds: Vec<_> = files.iter().filter_map(|f| f.extension()?.to_str()).collect();
    assert_eq!(kinds, ["idx", "log"], "{files:?}");

    let mut store = TolerantStore::with_segment_bytes(path, 4096);
    store.init().unwrap();
    assert_eq!(store.info().messages, 1);
    assert_eq!(store.info().last_seq, 2001);
}

/// It said that a message was of another stream, and nobody noticed.
#[test]
fn a_damaged_index_is_not_trusted() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("flipped");
    let mut store = TolerantStore::new(path.clone());
    store.init().unwrap();
    for _ in 0..3 {
        store.append(EntryRef { stream_id: 7, ..make_entry(b"s", b"value") }, 0).unwrap();
    }
    store.shutdown().unwrap();
    let index = segment::idx_path(&path, 1);
    let whole = fs::read(&index).unwrap();
    for at in 0..whole.len() {
        let mut damaged = whole.clone();
        damaged[at] ^= 1;
        fs::write(&index, damaged).unwrap();
        let mut store = TolerantStore::new(path.clone());
        store.init().unwrap();
        assert_eq!(store.stream_usage(7).messages, 3, "byte {at}");
        let last = store.read(3).unwrap().unwrap();
        assert_eq!((last.subject, last.payload), (&b"s"[..], &b"value"[..]), "byte {at}");
    }
}

/// An index without a checksum, from a broker of before.
#[test]
fn an_index_of_an_older_broker_is_read() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("older");
    let mut store = TolerantStore::new(path.clone());
    store.init().unwrap();
    store.append(make_entry(b"s", b"value"), 0).unwrap();
    store.shutdown().unwrap();
    let index = segment::idx_path(&path, 1);
    let mut bytes = fs::read(&index).unwrap();
    bytes.truncate(bytes.len() / recovery::IDX_RECORD * recovery::IDX_RECORD);
    // Only the index says this. What the scan finds has the time of the record.
    bytes[8] = 9;
    fs::write(&index, bytes).unwrap();
    let mut store = TolerantStore::new(path);
    store.init().unwrap();
    assert_eq!(store.read(1).unwrap().unwrap().timestamp, 9);
}

/// The sidecar index may describe records the data file no longer holds.
#[test]
fn an_index_past_the_end_of_its_segment_is_not_trusted() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cut");
    let mut store = TolerantStore::new(path.clone());
    store.init().unwrap();
    for _ in 0..3 {
        store.append(make_entry(b"s", b"value"), 0).unwrap();
    }
    store.shutdown().unwrap();
    let log = segment::log_path(&path, 1);
    let len = fs::metadata(&log).unwrap().len();
    let file = fs::OpenOptions::new().write(true).open(&log).unwrap();
    file.set_len(len - 4).unwrap();

    let mut store = TolerantStore::new(path);
    store.init().unwrap();
    let mut seen = 0;
    store.for_each(1, 9, &mut |_| seen += 1).unwrap();
    assert_eq!(seen, 2, "the cut record must be dropped, the others kept");
}

#[test]
fn tombstone_at_marks_and_persists() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("tombstone_test");

    {
        let mut store = TolerantStore::new(path.clone());
        store.init().unwrap();

        for i in 0..5u8 {
            store
                .append(
                    EntryRef {
                        subject: b"orders",
                        payload: &[i],
                        stream_id: 0,
                        flags: 0,
                        deliver_at_ms: 0,
                    },
                    0,
                )
                .unwrap();
        }

        // Tombstone seq 3
        assert!(store.tombstone_at(3));
        // Idempotent
        assert!(!store.tombstone_at(3));
        // Non-existent
        assert!(!store.tombstone_at(999));

        // Verify flag is set on read
        let mut flags = 0u8;
        store
            .get(3, &mut |e| {
                flags = e.flags;
            })
            .unwrap();
        assert_eq!(
            flags & crate::store::flags::TOMBSTONE,
            crate::store::flags::TOMBSTONE
        );
    }

    // Reopen and verify tombstone survives (active segment is mmap'd)
    {
        let mut store = TolerantStore::new(path);
        store.init().unwrap();

        let mut flags = 0u8;
        store
            .get(3, &mut |e| {
                flags = e.flags;
            })
            .unwrap();
        assert_eq!(
            flags & crate::store::flags::TOMBSTONE,
            crate::store::flags::TOMBSTONE
        );

        // Non-tombstoned entry is clean
        let mut flags2 = 0xff;
        store
            .get(2, &mut |e| {
                flags2 = e.flags;
            })
            .unwrap();
        assert_eq!(flags2 & crate::store::flags::TOMBSTONE, 0);
    }
}
