use std::path::Path;

use arbitro_store::{EntryRef, StoreError};

use super::journal::{
    DelayedAppendError, DelayedJournal, MAX_DELAY_MS, MAX_PENDING_DELAYED,
};
use crate::config::FsyncPolicy;

const NOW: u64 = 1_000;
const DUE: u64 = 61_000;

fn entry(stream_id: u32, payload: &[u8]) -> EntryRef<'_> {
    EntryRef {
        stream_id,
        subject: b"s.a",
        payload,
        flags: 0,
        deliver_at_ms: DUE,
    }
}

fn open(dir: &Path) -> DelayedJournal {
    DelayedJournal::open(dir, FsyncPolicy::None).unwrap()
}

fn log_size(dir: &Path) -> u64 {
    std::fs::metadata(dir.join("delayed.log")).unwrap().len()
}

/// The payloads that are due by `now_ms`, in order.
fn take(journal: &mut DelayedJournal, now_ms: u64) -> Vec<Vec<u8>> {
    let mut got = Vec::new();
    let stored = journal.mature(now_ms, usize::MAX, |entry| {
        got.push(entry.payload.to_vec());
        Ok(())
    });
    stored.unwrap();
    got
}

/// AUDIT P2-4. The cap was the broker's alone: one stream filling it refused
/// every other stream's delayed publishes.
#[test]
fn one_stream_cannot_take_the_room_of_the_others() {
    let mut journal = DelayedJournal::default();
    let mut accepted = 0;
    while journal.append(NOW, &entry(1, b"p")).is_ok() {
        accepted += 1;
        assert!(accepted <= MAX_PENDING_DELAYED, "the journal never refused");
    }
    journal.append(NOW, &entry(2, b"p")).expect("stream 1 took the room of stream 2");
}

/// A workflow has one waiting for each instance with a timeout.
#[test]
fn a_stream_has_room_for_many() {
    let mut journal = DelayedJournal::default();
    let refused = (0..100_000).position(|_| journal.append(NOW, &entry(1, b"p")).is_err());
    assert_eq!(refused, None);
}

/// AUDIT P2-4. What waits is in memory.
#[test]
fn there_is_a_byte_budget() {
    let mut journal = DelayedJournal::default();
    let payload = vec![0u8; 4 << 20];
    let refused = (0..80).any(|stream| journal.append(NOW, &entry(stream, &payload)).is_err());
    assert!(refused, "80 payloads of 4 MiB were all held in memory");
}

#[test]
fn a_delay_has_a_limit() {
    let mut journal = DelayedJournal::default();
    let late = |ms| EntryRef {
        deliver_at_ms: ms,
        ..entry(1, b"p")
    };
    journal.append(NOW, &late(NOW + MAX_DELAY_MS)).unwrap();
    let refused = journal.append(NOW, &late(NOW + MAX_DELAY_MS + 1));
    assert!(matches!(refused, Err(DelayedAppendError::DelayTooLarge)));
}

#[test]
fn messages_come_out_when_due_and_as_they_came() {
    let mut journal = DelayedJournal::default();
    for (due, payload) in [(3_000, b"3"), (2_000, b"1"), (2_000, b"2")] {
        let entry = EntryRef {
            deliver_at_ms: due,
            ..entry(1, payload)
        };
        journal.append(NOW, &entry).unwrap();
    }
    assert_eq!(take(&mut journal, 1_999), [b""; 0]);
    assert_eq!(take(&mut journal, 2_000), [b"1", b"2"]);
    assert_eq!(journal.next_due_ms(), Some(3_000));
    assert_eq!(take(&mut journal, 3_000), [b"3"]);
    assert!(journal.is_empty());
}

#[test]
fn a_log_whose_messages_are_all_done_is_empty() {
    let dir = tempfile::tempdir().unwrap();
    let mut journal = open(dir.path());
    for _ in 0..100 {
        journal.append(NOW, &entry(1, &[7; 1000])).unwrap();
        assert_eq!(take(&mut journal, DUE).len(), 1);
    }
    assert_eq!(log_size(dir.path()), 0);
}

/// One message that waits for days must not keep what came and went since.
#[test]
fn a_log_does_not_grow_while_something_waits() {
    let dir = tempfile::tempdir().unwrap();
    let mut journal = open(dir.path());
    let waits = EntryRef {
        deliver_at_ms: DUE + 1,
        ..entry(1, b"waits")
    };
    journal.append(NOW, &waits).unwrap();
    for _ in 0..50 {
        journal.append(NOW, &entry(1, &[7; 100_000])).unwrap();
        assert_eq!(take(&mut journal, DUE).len(), 1);
    }
    assert!(log_size(dir.path()) < 2 << 20, "{} bytes", log_size(dir.path()));
    journal.append(NOW, &entry(1, b"after")).unwrap();
    drop(journal);
    assert_eq!(take(&mut open(dir.path()), DUE + 1), [&b"after"[..], b"waits"]);
}

#[test]
fn half_a_record_does_not_spoil_the_ones_after_it() {
    let dir = tempfile::tempdir().unwrap();
    let mut journal = open(dir.path());
    journal.append(NOW, &entry(1, b"first")).unwrap();
    journal.append(NOW, &entry(1, b"half")).unwrap();
    drop(journal);
    let path = dir.path().join("delayed.log");
    let log = std::fs::OpenOptions::new().write(true).open(path).unwrap();
    log.set_len(log_size(dir.path()) - 2).unwrap();

    let mut journal = open(dir.path());
    journal.append(NOW, &entry(1, b"after")).unwrap();
    drop(journal);
    assert_eq!(take(&mut open(dir.path()), DUE), [&b"first"[..], b"after"]);
}

/// A power cut can leave the file longer than what reached it.
#[test]
fn empty_pages_are_not_messages() {
    let dir = tempfile::tempdir().unwrap();
    let mut journal = open(dir.path());
    journal.append(NOW, &entry(1, b"first")).unwrap();
    drop(journal);
    let path = dir.path().join("delayed.log");
    let log = std::fs::OpenOptions::new().write(true).open(path).unwrap();
    log.set_len(4096).unwrap();
    assert_eq!(take(&mut open(dir.path()), DUE), [b"first"]);
}

/// What the store did not take still waits, here and after a restart.
#[test]
fn a_message_waits_until_it_is_stored() {
    let dir = tempfile::tempdir().unwrap();
    let mut journal = open(dir.path());
    journal.append(NOW, &entry(1, b"m")).unwrap();
    let full = StoreError::Io(std::io::ErrorKind::StorageFull);
    assert_eq!(journal.mature(DUE, 10, |_| Err(full)), Err(full));
    assert_eq!(journal.len(), 1);
    drop(journal);
    assert_eq!(take(&mut open(dir.path()), DUE), [b"m"]);
}

#[test]
fn what_is_dropped_does_not_come_back() {
    let dir = tempfile::tempdir().unwrap();
    let mut journal = open(dir.path());
    journal.append(NOW, &entry(1, b"gone")).unwrap();
    journal.append(NOW, &entry(2, b"stays")).unwrap();
    assert_eq!(journal.retain(|entry| entry.stream_id != 1), 1);
    drop(journal);
    assert_eq!(take(&mut open(dir.path()), DUE), [b"stays"]);
}
