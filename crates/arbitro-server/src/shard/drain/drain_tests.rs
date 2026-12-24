use arbitro_engine_v2::types::*;
use arbitro_store::MemoryStore;
use bytes::Bytes;
use tokio::sync::mpsc::channel;

use super::harness::{got, only, Shard, STREAM};
use super::*;
use crate::shard::worker::tests::{ack, test_shard};

#[tokio::test]
async fn a_connection_that_is_gone_leaves_its_messages_to_the_next() {
    let mut s = Shard::new(0);
    s.consumer(1, 10, AckPolicy::Explicit);
    drop(s.subscribe(1, 1, 8));
    s.publish(3);
    s.turn().await;
    assert!(s.w.bindings.is_empty(), "the command worker was told");
    let mut next = s.subscribe(2, 1, 8);
    s.turn().await;
    assert_eq!(got(&mut next), [1, 2, 3]);
}

/// ROB-23.
#[tokio::test]
async fn a_writer_that_takes_nothing_is_given_up_and_a_slow_one_is_not() {
    let mut s = Shard::new(60);
    s.consumer(1, 10, AckPolicy::Explicit);
    s.consumer(2, 10, AckPolicy::Explicit);
    let (stuck, mut slow) = (s.subscribe(1, 1, 1), s.subscribe(2, 2, 1));
    let mut seqs = Vec::new();
    for _ in 0..4 {
        s.publish(1);
        s.turn().await;
        s.publish(1);
        assert_eq!(s.turn().await, Next::Soon, "both are full");
        seqs.extend(got(&mut slow));
        s.turn().await;
        seqs.extend(got(&mut slow));
        let stays = s.w.bindings.iter().map(|b| b.consumer_id.0);
        if stays.eq([2]) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(35)).await;
    }
    let left: Vec<_> = s.w.bindings.iter().map(|b| b.consumer_id.0).collect();
    assert_eq!(left, [2]);
    assert!(seqs.iter().copied().eq(1..=seqs.len() as u64), "{seqs:?}");
    assert_eq!(stuck.len(), 1);
}

#[tokio::test]
async fn a_full_writer_is_in_nobody_elses_way() {
    let mut s = Shard::new(0);
    s.consumer(1, 10, AckPolicy::Explicit);
    s.consumer(2, 10, AckPolicy::Explicit);
    let (mut full, mut open) = (s.subscribe(1, 1, 1), s.subscribe(2, 2, 8));
    s.publish(1);
    s.turn().await;
    s.publish(4);
    assert_eq!(s.turn().await, Next::Soon);
    assert_eq!(got(&mut open), [1, 2, 3, 4, 5]);
    assert_eq!(got(&mut full), [1]);
    assert_eq!(s.turn().await, Next::Parked);
    assert_eq!(got(&mut full), [2, 3, 4, 5]);
}

/// Both are owed a message, and one has no room for it.
#[tokio::test]
async fn a_full_writer_does_not_keep_what_another_is_owed() {
    for queues in [[0, 0], [1, 2]] {
        let mut s = Shard::new(0);
        let [full, mut open] = [(1, 1), (2, 8)].map(|(id, room)| {
            s.consumer_in(QueueId(queues[id as usize - 1]), id, 100, AckPolicy::Explicit);
            s.subscribe(u64::from(id), id, room)
        });
        s.publish(1);
        s.turn().await;
        // Another one goes first every turn.
        for _ in 0..4 {
            assert_eq!(got(&mut open), [1], "{queues:?}");
            [1, 2].iter().for_each(|&id| s.nacks(u64::from(id), id, 1));
            s.turn().await;
        }
        assert_eq!((full.len(), got(&mut open)), (1, vec![1]));
    }
}

/// The same for who has a backlog to read: with a member of its group that has
/// no room, and with two that have credit for one message between them.
#[tokio::test]
async fn who_has_a_backlog_reads_it_whoever_else_has_no_room() {
    for turns in 0..3 {
        let mut s = Shard::new(0);
        s.consumer(1, 1, AckPolicy::None);
        s.consumer(2, 1, AckPolicy::Explicit);
        s.consumer_in(QueueId(1), 3, 100, AckPolicy::Explicit);
        let mut ahead = s.subscribe(1, 1, 8);
        s.publish(3);
        s.turn().await;
        assert_eq!(got(&mut ahead), [1, 2, 3]);
        for _ in 0..turns {
            s.turn().await;
        }
        let _two = [2, 3].map(|conn| s.subscribe(conn, 2, 8));
        let (tx, _full) = channel(1);
        tx.try_send(Bytes::new()).unwrap();
        s.subscribe_over(&tx, vec![], 4, 3);
        let mut open = s.subscribe(5, 3, 8);
        s.turn().await;
        assert_eq!(got(&mut open), [1, 2, 3]);
    }
}

/// The same, when the last credit went to one that walked before.
#[tokio::test]
async fn who_is_behind_walks_also_after_one_without_credit() {
    for turns in 0..3 {
        let mut s = Shard::new(0);
        s.consumer(1, 1, AckPolicy::None);
        [2, 3].iter().for_each(|&id| s.consumer(id, 1, AckPolicy::Explicit));
        let _ahead = s.subscribe(1, 1, 64);
        let _two = ["s.a", "s.b"].map(|of| s.subscribe_to(only(of), 2, 2, 8));
        let mut other = s.subscribe_to(only("s.c"), 3, 3, 8);
        // Each stands at a chunk of its own.
        s.publish_each(&["s.c", "s.a", "s.b", "s.b"]);
        s.publish_to(STREAM, b"s.z", 100);
        s.publish_each(&["s.a"]);
        s.publish_to(STREAM, b"s.z", 100);
        s.publish_each(&["s.c"]);
        while s.turn().await == Next::Again {}
        for _ in 0..turns {
            s.turn().await;
        }
        assert_eq!(got(&mut other), [1]);
        s.acks(3, 3, 1);
        s.acks(2, 2, 2);
        s.turn().await;
        assert_eq!(got(&mut other), [206]);
    }
}

/// Two left a message each. They come from two places to the same member.
#[tokio::test]
async fn a_member_is_given_all_that_others_left() {
    for (window, at_once) in [(1, 1), (8, 2)] {
        let mut s = Shard::new(0);
        s.consumer_in(QueueId(1), 1, 8, AckPolicy::Explicit);
        s.consumer_in(QueueId(1), 2, window, AckPolicy::Explicit);
        let _two = [1, 2].map(|n| s.subscribe_to(only(&format!("s.{n}")), n, 1, 8));
        s.publish_each(&["s.1", "s.2"]);
        s.turn().await;
        (1..=2).for_each(|conn| s.disconnect(conn));
        let mut heir = s.subscribe(3, 2, 8);
        let mut given = Vec::new();
        while given.len() < 2 {
            while s.turn().await == Next::Again {}
            let now = got(&mut heir);
            assert_eq!(now.len(), at_once, "after {given:?}");
            now.iter().for_each(|&seq| s.acks(3, 2, seq));
            given.extend(now);
        }
        given.sort_unstable();
        assert_eq!(given, [1, 2]);
    }
}

#[tokio::test]
async fn a_late_one_is_given_what_nobody_was() {
    for queue in [0, 1] {
        let mut s = Shard::new(0);
        s.consumer_in(QueueId(queue), 1, 100, AckPolicy::Explicit);
        let mut early = s.subscribe_to(only("s.a"), 1, 1, 8);
        s.publish_each(&["s.a", "s.b", "s.a", "s.b"]);
        s.turn().await;
        assert_eq!(got(&mut early), [1, 3]);
        let mut late = s.subscribe(2, 1, 8);
        s.turn().await;
        assert_eq!(got(&mut late), [2, 4], "queue {queue}");
    }
}

#[tokio::test]
async fn two_consumers_on_one_socket_are_each_given_their_own() {
    let mut s = Shard::new(0);
    let (tx, mut rx) = channel(8);
    for id in [1, 2] {
        s.consumer_in(QueueId(id), id, 100, AckPolicy::Explicit);
        s.subscribe_over(&tx, vec![], 1, id);
    }
    s.publish(1);
    s.turn().await;
    assert_eq!(got(&mut rx), [1, 1]);
    (1..=2).for_each(|id| s.nacks(1, id, 1));
    s.turn().await;
    assert_eq!(got(&mut rx), [1, 1]);
}

#[tokio::test]
async fn a_message_that_cannot_be_read_is_not_stepped_over() {
    let mut s = Shard::new(0);
    s.consumer(1, 10, AckPolicy::Explicit);
    let mut rx = s.subscribe(1, 1, 8);
    s.publish(4);
    s.watch.broken.store(3, Ordering::Relaxed);
    assert_eq!(s.turn().await, Next::Soon);
    assert_eq!(got(&mut rx), [1, 2]);
    s.watch.broken.store(0, Ordering::Relaxed);
    s.turn().await;
    assert_eq!(got(&mut rx), [3, 4]);
}

/// Every publish wakes the drain, and wants the store for the next one.
#[tokio::test]
async fn the_store_is_left_alone_when_nobody_can_take_anything() {
    let mut s = Shard::new(0);
    s.consumer(1, 2, AckPolicy::Explicit);
    s.publish(5);
    s.turn().await;
    assert_eq!(s.looks(), 0, "nobody is subscribed");
    let mut rx = s.subscribe(1, 1, 8);
    s.looks();
    s.turn().await;
    assert_eq!(got(&mut rx), [1, 2]);
    assert_eq!(s.looks(), 1);
    s.publish(5);
    assert_eq!(s.turn().await, Next::Parked);
    assert_eq!(s.looks(), 0, "its window is full");
}

/// With thousands of subscriptions behind, reading on for each of them was all
/// the shard did.
#[tokio::test]
async fn whoever_finds_the_window_used_up_reads_nothing() {
    let mut s = Shard::new(0);
    s.consumer_in(QueueId(1), 1, 1, AckPolicy::Explicit);
    let subject = |n: u32| format!("s.{n}").into_bytes();
    let mut members: Vec<_> =
        (0..10).map(|n| s.subscribe_to(vec![subject(n)], 1, 1, 100)).collect();
    (0..10).for_each(|n| s.publish_to(STREAM, &subject(n), 1));
    s.publish(90);
    let mut given = Vec::new();
    for round in 0..10 {
        while s.turn().await == Next::Again {}
        // Who is given one reads on to the end, once.
        let reads = s.watch.reads.swap(0, Ordering::Relaxed);
        assert!(reads <= 100, "{reads} for one message");
        given.extend(members.iter_mut().flat_map(got));
        assert_eq!(given.len(), round + 1, "{given:?}");
        assert_eq!(s.w.handle_ack(ack(1, ConsumerId(1), given[round])), 1);
    }
    given.sort_unstable();
    assert_eq!(given, (1..=10).collect::<Vec<_>>());
}

#[tokio::test]
async fn a_full_window_does_not_hold_up_a_subscription_without_acks() {
    let mut s = Shard::new(0);
    s.consumer(1, 1, AckPolicy::Explicit);
    s.consumer(2, 1, AckPolicy::None);
    let (mut acks, mut forgets) = (s.subscribe(1, 1, 8), s.subscribe(2, 2, 8));
    s.publish(100);
    s.turn().await;
    assert_eq!(got(&mut acks), [1]);
    assert_eq!(got(&mut forgets), (1..=100).collect::<Vec<_>>());
}

/// The seqs of a shard are those of all its streams. Between two calls of a
/// service there is a reply, and by its seq one instance got every call.
#[tokio::test]
async fn a_group_takes_turns_whatever_is_stored_in_between() {
    let mut s = Shard::new(0);
    s.consumer_in(QueueId(1), 1, 100, AckPolicy::Explicit);
    s.consumer_in(QueueId(2), 2, 100, AckPolicy::Explicit);
    let mut members = [(1, 1), (2, 1), (3, 2), (4, 2), (5, 2)]
        .map(|(conn, consumer)| s.subscribe(conn, consumer, 8));
    for between in [0, 1, 2, 3, 5, 1] {
        s.publish(1);
        s.publish_to(StreamId(2), b"s.a", between);
        s.turn().await;
    }
    assert_eq!(members.each_mut().map(|m| got(m).len()), [3, 3, 2, 2, 2]);
}

#[tokio::test]
async fn the_share_of_a_full_member_goes_to_all_others() {
    let mut s = Shard::new(0);
    s.consumer_in(QueueId(1), 1, 100, AckPolicy::Explicit);
    let mut members = [(1, 1), (2, 8), (3, 8)].map(|(conn, room)| s.subscribe(conn, 1, room));
    for _ in 0..9 {
        s.publish(1);
        s.turn().await;
    }
    assert_eq!(members.each_mut().map(|m| got(m).len()), [1, 4, 4]);
}

/// The last work and the shutdown come together: the one must not clear the
/// signal of the other.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shutdown_is_not_lost_on_a_drain_that_is_waking_up() {
    for i in 0..4_000 {
        let config = DrainConfig {
            max_feed: 1024,
            stall_evict_ms: 0,
        };
        let (_w, parts) = test_shard(Box::new(MemoryStore::new()), config);
        let (gate, running) = (Arc::clone(&parts.gate), Arc::clone(&parts.running));
        let drain = tokio::spawn(DrainWorker::new(parts).run());
        gate.release();
        (0..i % 400).for_each(|_| std::hint::spin_loop());
        running.store(false, Ordering::Relaxed);
        gate.release();
        let ended = tokio::time::timeout(Duration::from_secs(5), drain).await;
        assert!(ended.is_ok(), "round {i}: asleep for ever");
    }
}
