//! What both stores must do alike.

use std::time::{Duration, Instant};

use crate::store::flags::TOMBSTONE;
use crate::{EntryRef, Keep, MemoryStore, Store, StreamUsage, TolerantStore};

const SEGMENT: usize = 4096;
/// Three of these fill a segment, whatever the store adds to a record.
const BIG: usize = 1200;

fn each_store(check: impl Fn(&mut dyn Store)) {
    check(&mut MemoryStore::with_segment_size(SEGMENT, 16));
    let dir = tempfile::tempdir().unwrap();
    let mut durable =
        TolerantStore::with_segment_bytes(dir.path().join("store"), SEGMENT as u64);
    durable.init().unwrap();
    check(&mut durable);
}

/// One message per `(stream, ts)`, seqs from 1.
fn fill(store: &mut dyn Store, size: usize, messages: &[(u32, u64)]) {
    let payload = vec![7; size];
    for &(stream_id, ts) in messages {
        let entry = EntryRef {
            stream_id,
            subject: b"s",
            payload: &payload,
            flags: 0,
            deliver_at_ms: 0,
        };
        store.append(entry, ts).unwrap();
    }
}

fn live(store: &dyn Store) -> Vec<u64> {
    let mut seqs = Vec::new();
    let end = store.info().last_seq + 1;
    store
        .for_each(0, end, &mut |e| {
            if e.flags & TOMBSTONE == 0 {
                seqs.push(e.seq);
            }
        })
        .unwrap();
    seqs
}

/// Until at least `least` messages are freed: what is still being written out
/// is left for a later call.
fn reclaim_all(store: &mut dyn Store, least: u64) {
    let patience = Instant::now() + Duration::from_secs(10);
    let mut freed = 0;
    while freed < least {
        assert!(Instant::now() < patience, "{freed} of {least} freed");
        match store.reclaim() {
            0 => std::thread::sleep(Duration::from_millis(1)),
            n => freed += n,
        }
    }
}

#[test]
fn trimming_drops_a_streams_oldest_and_leaves_its_neighbour() {
    let keep = Keep::default();
    let cases = [
        (Keep { max_msgs: 2, ..keep }, vec![1, 5, 6]),
        (Keep { max_bytes: 2, ..keep }, vec![1, 6]),
        (Keep { min_ts: 40, ..keep }, vec![1, 4, 5, 6]),
        (Keep { min_seq: 6, ..keep }, vec![1, 6]),
        (keep, vec![1, 2, 3, 4, 5, 6]),
    ];
    for (keep, left) in cases {
        each_store(|store| {
            fill(store, 1, &[(9, 1), (7, 20), (7, 30), (7, 40), (7, 50), (7, 60)]);
            let died = 6 - left.len() as u64;
            assert_eq!(store.trim_stream(7, &keep, 100), died, "{keep:?}");
            assert_eq!(live(store), left, "{keep:?}");
            assert_eq!(store.stream_usage(9).messages, 1);
        });
    }
}

#[test]
fn trimming_stops_at_its_budget_and_goes_on_from_there() {
    each_store(|store| {
        fill(store, 1, &[(7, 1); 10]);
        let keep = Keep { max_msgs: 1, ..Keep::default() };
        // One that died on its own must not cost anything.
        assert!(store.tombstone_at(1));
        assert_eq!(store.trim_stream(7, &keep, 5), 5);
        assert_eq!(store.trim_stream(7, &keep, 5), 3);
        assert_eq!(store.trim_stream(7, &keep, 5), 0);
        assert_eq!(live(store), [10]);
    });
}

/// An old message of a quiet stream must not pin its neighbour's dead ones.
#[test]
fn reclaiming_frees_dead_messages_behind_a_live_one() {
    each_store(|store| {
        fill(store, BIG, &[(9, 1), (7, 1), (7, 1)]);
        fill(store, BIG, &[(7, 1); 12]);
        fill(store, BIG, &[(9, 1)]);
        assert_eq!(store.tombstone_stream(7), 14);
        reclaim_all(store, 12);
        assert_eq!(store.info().messages, 2);
        assert_eq!(live(store), [1, 16]);

        // Lookups past the hole, by seq and by range.
        for seq in [1, 16] {
            let found = store
                .get(seq, &mut |e| assert_eq!((e.seq, e.payload.len()), (seq, BIG)))
                .unwrap();
            assert!(found, "seq {seq}");
        }
        assert!(!store.get(8, &mut |_| ()).unwrap());
        assert_eq!([0, 1, 8, 16, 17].map(|seq| store.seek(seq)).to_vec(), [
            Some(1),
            Some(1),
            // A dead one in the active segment, or the live one after it.
            store.seek(8).filter(|seq| (9..=16).contains(seq)),
            Some(16),
            None,
        ]);
        let mut seen = Vec::new();
        store.for_each(5, 16, &mut |e| seen.push(e.seq)).unwrap();
        assert!(!seen.contains(&16), "the end is exclusive: {seen:?}");

        fill(store, BIG, &[(7, 1)]);
        assert_eq!(store.info().last_seq, 17);
        assert_eq!(store.stream_usage(7).messages, 1);
    });
}

#[test]
fn an_emptied_store_goes_on_numbering() {
    each_store(|store| {
        fill(store, BIG, &[(7, 1); 9]);
        assert_eq!(store.purge(), 9);
        assert_eq!(store.stream_usage(7), StreamUsage::default());
        assert_eq!(live(store), [0u64; 0]);
        fill(store, BIG, &[(7, 1); 4]);
        assert_eq!(live(store), [10, 11, 12, 13]);
        assert_eq!(store.info().first_seq, 10);
    });
}

#[test]
fn seqs_can_be_skipped_but_not_given_out_twice() {
    each_store(|store| {
        fill(store, BIG, &[(7, 1); 4]);
        store.skip_to(9);
        assert_eq!(store.info().last_seq, 8);
        fill(store, BIG, &[(7, 1); 4]);
        store.skip_to(3);
        fill(store, BIG, &[(7, 1)]);
        assert_eq!(live(store), [1, 2, 3, 4, 9, 10, 11, 12, 13]);
        assert_eq!(store.seek(5), Some(9));
        assert!(store.tombstone_at(10));
        assert!(!store.tombstone_at(6));
    });
}

/// Seqs of messages that died behind one that lives on are forgotten too.
#[test]
fn one_old_message_does_not_keep_every_later_seq() {
    each_store(|store| {
        for _ in 0..4 {
            fill(store, 1, &[(7, 1); 1000]);
            let last = store.info().last_seq;
            for seq in last - 998..=last {
                assert!(store.tombstone_at(seq));
            }
        }
        assert_eq!(live(store), [1, 1001, 2001, 3001]);
        let keep = Keep { max_msgs: 1, ..Keep::default() };
        assert_eq!(store.trim_stream(7, &keep, 100), 3);
        assert_eq!(live(store), [3001]);
    });
}
