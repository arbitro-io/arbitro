use super::*;

#[test]
fn append_and_read() {
    let mut s = MemoryStore::new();
    let seq = s
        .append(
            EntryRef {
                subject: b"orders.created",
                payload: b"{}",
                stream_id: 0,
                flags: 0,
                deliver_at_ms: 0,
            },
            1000,
        )
        .unwrap();
    assert_eq!(seq, 1);

    let e = s.read(1).unwrap().unwrap();
    assert_eq!(e.subject, b"orders.created");
    assert_eq!(e.payload, b"{}");
    assert_eq!(e.timestamp, 1000);
}

#[test]
fn append_batch() {
    let mut s = MemoryStore::new();
    let entries = [
        EntryRef {
            subject: b"a",
            payload: b"1",
            stream_id: 0,
            flags: 0,
            deliver_at_ms: 0,
        },
        EntryRef {
            subject: b"b",
            payload: b"2",
            stream_id: 0,
            flags: 0,
            deliver_at_ms: 0,
        },
        EntryRef {
            subject: b"c",
            payload: b"3",
            stream_id: 0,
            flags: 0,
            deliver_at_ms: 0,
        },
    ];
    let first = s.append_batch(&entries, 100).unwrap();
    assert_eq!(first, 1);
    assert_eq!(s.info().messages, 3);

    let e2 = s.read(2).unwrap().unwrap();
    assert_eq!(e2.subject, b"b");
}

#[test]
fn read_range() {
    let mut s = MemoryStore::new();
    for i in 0..5 {
        s.append(
            EntryRef {
                subject: b"x",
                payload: &[i],
                stream_id: 0,
                flags: 0,
                deliver_at_ms: 0,
            },
            0,
        )
        .unwrap();
    }
    let range = s.read_range(2, 5).unwrap();
    assert_eq!(range.len(), 3);
    assert_eq!(range[0].seq, 2);
    assert_eq!(range[2].seq, 4);
}

#[test]
fn read_not_found() {
    let s = MemoryStore::new();
    assert!(s.read(1).unwrap().is_none());
    assert!(s.read(999).unwrap().is_none());
}

#[test]
fn purge() {
    let mut s = MemoryStore::new();
    for i in 0..10 {
        s.append(
            EntryRef {
                subject: b"x",
                payload: &[i],
                stream_id: 0,
                flags: 0,
                deliver_at_ms: 0,
            },
            0,
        )
        .unwrap();
    }
    let deleted = s.purge();
    assert_eq!(deleted, 10);
    assert_eq!(s.info().messages, 0);
    assert_eq!(s.info().first_seq, 11);

    let seq = s
        .append(
            EntryRef {
                subject: b"y",
                payload: b"new",
                stream_id: 0,
                flags: 0,
                deliver_at_ms: 0,
            },
            0,
        )
        .unwrap();
    assert_eq!(seq, 11);
}

#[test]
fn drain_by_subject() {
    let mut s = MemoryStore::new();
    s.append(
        EntryRef {
            subject: b"orders.created",
            payload: b"1",
            stream_id: 0,
            flags: 0,
            deliver_at_ms: 0,
        },
        0,
    )
    .unwrap();
    s.append(
        EntryRef {
            subject: b"orders.updated",
            payload: b"2",
            stream_id: 0,
            flags: 0,
            deliver_at_ms: 0,
        },
        0,
    )
    .unwrap();
    s.append(
        EntryRef {
            subject: b"orders.created",
            payload: b"3",
            stream_id: 0,
            flags: 0,
            deliver_at_ms: 0,
        },
        0,
    )
    .unwrap();
    s.append(
        EntryRef {
            subject: b"payments.done",
            payload: b"4",
            stream_id: 0,
            flags: 0,
            deliver_at_ms: 0,
        },
        0,
    )
    .unwrap();

    let drained = s.drain(0, b"orders.created");
    assert_eq!(drained, 2);
    assert_eq!(s.info().messages, 2);

    assert_eq!(live(&s, |e| e.seq), [2, 4]);
}

fn live<T>(s: &MemoryStore, what: impl Fn(&Entry<'_>) -> T) -> Vec<T> {
    let mut found = Vec::new();
    s.for_each(0, u64::MAX, &mut |e| {
        if e.flags & crate::store::flags::TOMBSTONE == 0 {
            found.push(what(e));
        }
    })
    .unwrap();
    found
}

#[test]
fn drain_with_wildcard() {
    let mut s = MemoryStore::new();
    s.append(
        EntryRef {
            subject: b"orders.created",
            payload: b"1",
            stream_id: 0,
            flags: 0,
            deliver_at_ms: 0,
        },
        0,
    )
    .unwrap();
    s.append(
        EntryRef {
            subject: b"orders.updated",
            payload: b"2",
            stream_id: 0,
            flags: 0,
            deliver_at_ms: 0,
        },
        0,
    )
    .unwrap();
    s.append(
        EntryRef {
            subject: b"payments.done",
            payload: b"3",
            stream_id: 0,
            flags: 0,
            deliver_at_ms: 0,
        },
        0,
    )
    .unwrap();

    let drained = s.drain(0, b"orders.>");
    assert_eq!(drained, 2);
    assert_eq!(s.info().messages, 1);

    let remaining = s.read(3).unwrap().unwrap();
    assert_eq!(remaining.subject, b"payments.done");
}

/// A shard holds several streams. Draining one must not touch the
/// others, however well their subjects match the pattern.
#[test]
fn drain_is_scoped_to_its_stream() {
    let mut s = MemoryStore::new();
    for (stream_id, subject) in [
        (7u32, &b"orders.created"[..]),
        (7, b"orders.paid"),
        (9, b"orders.created"), // neighbour, identical subject
        (9, b"orders.paid"),
    ] {
        s.append(
            EntryRef {
                subject,
                payload: b"x",
                stream_id,
                flags: 0,
                deliver_at_ms: 0,
            },
            0,
        )
        .unwrap();
    }

    let drained = s.drain(7, b"orders.>");
    assert_eq!(drained, 2, "only stream 7's two entries may go");
    assert_eq!(s.info().messages, 2, "stream 9 must be untouched");

    assert_eq!(
        live(&s, |e| e.stream_id),
        [9, 9],
        "the survivors must all belong to the neighbour stream"
    );
}

/// An empty pattern means "everything in this stream" — and still
/// nothing outside it.
#[test]
fn drain_with_empty_subject_takes_the_whole_stream_only() {
    let mut s = MemoryStore::new();
    for (stream_id, subject) in [
        (1u32, &b"a.one"[..]),
        (1, b"b.two"),
        (2, b"a.one"),
    ] {
        s.append(
            EntryRef {
                subject,
                payload: b"x",
                stream_id,
                flags: 0,
                deliver_at_ms: 0,
            },
            0,
        )
        .unwrap();
    }

    let drained = s.drain(1, b"");
    assert_eq!(drained, 2, "both of stream 1's entries, whatever the subject");
    assert_eq!(s.info().messages, 1);

    assert_eq!(live(&s, |e| e.stream_id), [2]);
}

#[test]
fn info_tracks_bytes() {
    let mut s = MemoryStore::new();
    s.append(
        EntryRef {
            subject: b"ab",
            payload: b"cd",
            stream_id: 0,
            flags: 0,
            deliver_at_ms: 0,
        },
        0,
    )
    .unwrap();
    assert_eq!(s.info().bytes, 4);
    s.append(
        EntryRef {
            subject: b"ef",
            payload: b"ghij",
            stream_id: 0,
            flags: 0,
            deliver_at_ms: 0,
        },
        0,
    )
    .unwrap();
    assert_eq!(s.info().bytes, 10);
}

#[test]
fn empty_batch_returns_next_seq() {
    let mut s = MemoryStore::new();
    s.append(
        EntryRef {
            subject: b"x",
            payload: b"y",
            stream_id: 0,
            flags: 0,
            deliver_at_ms: 0,
        },
        0,
    )
    .unwrap();
    let seq = s.append_batch(&[], 0).unwrap();
    assert_eq!(seq, 2);
}

#[test]
fn for_each_borrows_without_clone() {
    let mut s = MemoryStore::new();
    s.append(
        EntryRef {
            subject: b"a",
            payload: b"1",
            stream_id: 0,
            flags: 0,
            deliver_at_ms: 0,
        },
        0,
    )
    .unwrap();
    s.append(
        EntryRef {
            subject: b"b",
            payload: b"2",
            stream_id: 0,
            flags: 0,
            deliver_at_ms: 0,
        },
        0,
    )
    .unwrap();

    let mut seen = 0;
    s.for_each(1, 3, &mut |e| {
        assert!(matches!(e.subject, b"a" | b"b"));
        seen += 1;
    })
    .unwrap();
    assert_eq!(seen, 2);
}

#[test]
fn get_borrows_without_clone() {
    let mut s = MemoryStore::new();
    s.append(
        EntryRef {
            subject: b"hello",
            payload: b"world",
            stream_id: 0,
            flags: 0,
            deliver_at_ms: 0,
        },
        42,
    )
    .unwrap();

    let mut captured_ts = 0;
    let found = s
        .get(1, &mut |e| {
            captured_ts = e.timestamp;
            assert_eq!(e.subject, b"hello");
        })
        .unwrap();
    assert!(found);
    assert_eq!(captured_ts, 42);
}

/// Verify rotation actually happens when entries exceed segment_size.
#[test]
fn rotation_when_segment_full() {
    let mut s = MemoryStore::with_segment_size(MIN_SEGMENT_SIZE, 16);
    // MIN_SEGMENT_SIZE = 4096. Each entry here is 1 + 1024 = 1025 bytes,
    // so 4 entries fit in one segment, the 5th triggers rotation.
    let payload = vec![0u8; 1024];
    for _ in 0..6 {
        s.append(
            EntryRef {
                subject: b"x",
                payload: &payload,
                stream_id: 0,
                flags: 0,
                deliver_at_ms: 0,
            },
            0,
        )
        .unwrap();
    }
    // 6 entries, 2 segments expected (4 + 2 = 6 under 4096 each).
    assert_eq!(s.info().messages, 6);
    assert!(
        s.sealed.next() > 0,
        "at least one segment should be sealed"
    );

    // Verify we can still read across segments.
    for i in 1..=6 {
        let e = s.read(i).unwrap().expect("entry present");
        assert_eq!(e.payload.len(), 1024);
    }

    let mut seen = 0;
    s.for_each(1, 7, &mut |_| seen += 1).unwrap();
    assert_eq!(seen, 6);
}

#[test]
fn tombstone_at_marks_entry() {
    let mut s = MemoryStore::new();
    for i in 0..5u8 {
        s.append(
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
    assert!(s.tombstone_at(3));
    // Idempotent — second call returns false
    assert!(!s.tombstone_at(3));
    // Non-existent seq
    assert!(!s.tombstone_at(999));

    // Read still returns the entry (tombstone is metadata)
    let e = s.read(3).unwrap().unwrap();
    assert_eq!(
        e.flags & crate::store::flags::TOMBSTONE,
        crate::store::flags::TOMBSTONE
    );

    // Non-tombstoned entries are clean
    let e2 = s.read(2).unwrap().unwrap();
    assert_eq!(e2.flags & crate::store::flags::TOMBSTONE, 0);
}

#[test]
fn tombstone_across_sealed_segments() {
    let mut s = MemoryStore::with_segment_size(MIN_SEGMENT_SIZE, 16);
    let payload = vec![0u8; 1024];
    // Append enough to trigger rotation (5 entries ~5KB > 4096)
    for _ in 0..6 {
        s.append(
            EntryRef {
                subject: b"x",
                payload: &payload,
                stream_id: 0,
                flags: 0,
                deliver_at_ms: 0,
            },
            0,
        )
        .unwrap();
    }
    assert!(s.sealed.next() > 0);

    // Tombstone entry in the first (sealed) segment
    assert!(s.tombstone_at(1));
    let e = s.read(1).unwrap().unwrap();
    assert_eq!(
        e.flags & crate::store::flags::TOMBSTONE,
        crate::store::flags::TOMBSTONE
    );

    // Tombstone entry in the active segment
    assert!(s.tombstone_at(6));
    let e = s.read(6).unwrap().unwrap();
    assert_eq!(
        e.flags & crate::store::flags::TOMBSTONE,
        crate::store::flags::TOMBSTONE
    );
}
