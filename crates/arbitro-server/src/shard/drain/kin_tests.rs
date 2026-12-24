//! Places of one addressee, and what they do for each other.

use arbitro_engine_v2::types::*;
use bytes::Bytes;
use tokio::sync::mpsc::channel;

use super::cycle::Next;
use super::harness::{got, only, Shard};
use crate::shard::worker::tests::ack;

/// It took message 3 ahead of 2, and from then on 2 counted as finished: the
/// next member began after it, and the one that had it ahead stepped over it.
#[tokio::test]
async fn what_a_member_left_does_not_go_ahead_of_what_the_other_has_to_read() {
    let mut s = Shard::new(0);
    s.consumer_in(QueueId(1), 1, 1, AckPolicy::Explicit);
    s.consumer_in(QueueId(1), 2, 10, AckPolicy::Explicit);
    let mut wide = s.subscribe(1, 1, 8);
    let mut narrow = s.subscribe_to(only("s.b"), 2, 2, 8);
    s.publish_each(&["s.c", "s.a", "s.b"]);
    s.turn().await;
    assert_eq!((got(&mut wide), got(&mut narrow)), (vec![1], vec![3]));

    s.disconnect(2);
    s.acks(1, 1, 1);
    s.turn().await;
    let mut late = s.subscribe_to(only("s.a"), 3, 2, 8);
    let mut given = Vec::new();
    for _ in 0..4 {
        s.turn().await;
        for seq in got(&mut wide) {
            s.acks(1, 1, seq);
            given.push(seq);
        }
        given.extend(got(&mut late));
    }
    assert_eq!(given, [2, 3]);
}

/// One socket is slow, another is done with everything. What the slow one still
/// has to read is not behind it because it subscribes to a part of it again.
#[tokio::test]
async fn a_new_sibling_takes_nothing_from_the_one_that_is_behind() {
    let mut s = Shard::new(0);
    s.consumer(1, 10, AckPolicy::Explicit);
    let (tx, mut slow) = channel(1);
    s.subscribe_over(&tx, only("s.*"), 1, 1);
    let mut other = s.subscribe(2, 1, 8);
    tx.try_send(Bytes::new()).unwrap();
    s.publish_each(&["s.a", "s.b"]);
    s.turn().await;
    got(&mut other).into_iter().for_each(|seq| s.acks(2, 1, seq));
    s.subscribe_over(&tx, only("s.b"), 1, 1);
    slow.try_recv().unwrap();
    s.turn().await;
    assert_eq!(got(&mut slow), [1, 2]);
}

/// The same, but the new one stepped over it, and the other was away then.
#[tokio::test]
async fn what_a_sibling_stepped_over_was_not_sent() {
    let mut s = Shard::new(0);
    s.consumer(1, 10, AckPolicy::Explicit);
    let (tx, mut rx) = channel(8);
    let away = s.subscribe_over(&tx, only("s.*"), 1, 1);
    let mut other = s.subscribe_to(only("s.a"), 2, 1, 8);
    s.unsubscribe(1, 1, away);
    s.publish(1);
    s.turn().await;
    assert_eq!(got(&mut other), [1]);
    s.subscribe_over(&tx, vec![], 1, 1);
    s.turn().await;
    assert_eq!(got(&mut rx), [0u64; 0]);
    s.subscribe_over(&tx, only("s.*"), 1, 1);
    s.turn().await;
    assert_eq!(got(&mut rx), [1]);
}

/// The same, but the new one goes on where a third socket left off.
#[tokio::test]
async fn what_was_sent_to_another_socket_was_not_sent_to_this_one() {
    let mut s = Shard::new(0);
    s.consumer(1, 10, AckPolicy::Explicit);
    let mut gone = s.subscribe_to(only("s.a"), 1, 1, 8);
    let (tx, mut slow) = channel(1);
    s.subscribe_over(&tx, only("s.*"), 2, 1);
    tx.try_send(Bytes::new()).unwrap();
    s.publish(1);
    s.turn().await;
    assert_eq!(got(&mut gone), [1]);
    s.acks(1, 1, 1);
    s.disconnect(1);
    s.subscribe_over(&tx, only("s.a"), 2, 1);
    slow.try_recv().unwrap();
    s.turn().await;
    assert_eq!(got(&mut slow), [1]);
}

/// A subject limit held 3 back for one of them, and it left. The other one, on
/// the same socket, had taken it for sent.
#[tokio::test]
async fn what_a_sibling_waits_for_was_not_sent() {
    let mut s = Shard::new(0);
    s.consumer(1, 10, AckPolicy::Explicit);
    s.w.engine.set_max_subject_inflight(ConsumerId(1), b"s.b", 1).unwrap();
    let (tx, mut rx) = channel(1);
    s.subscribe_over(&tx, only("s.*"), 1, 1);
    let narrow = s.subscribe_over(&tx, only("s.b"), 1, 1);
    s.publish_each(&["s.b"]);
    s.turn().await;
    s.publish_each(&["s.a", "s.b"]);
    s.turn().await;
    assert_eq!(got(&mut rx), [1]);
    s.turn().await;
    assert_eq!(got(&mut rx), [2]);
    s.unsubscribe(1, 1, narrow);
    s.acks(1, 1, 1);
    s.turn().await;
    assert_eq!(got(&mut rx), [3]);
}

/// The same, but somebody on another socket takes what the first one leaves.
#[tokio::test]
async fn what_a_sibling_waits_for_may_go_to_another_socket() {
    let mut s = Shard::new(0);
    s.consumer(1, 10, AckPolicy::Explicit);
    s.w.engine.set_max_subject_inflight(ConsumerId(1), b"s.b", 1).unwrap();
    let (tx, mut rx) = channel(8);
    let narrow = s.subscribe_over(&tx, only("s.b"), 1, 1);
    let wide = s.subscribe_over(&tx, only("s.*"), 1, 1);
    s.turn().await;
    s.unsubscribe(1, 1, wide);
    s.publish_each(&["s.b", "s.b"]);
    s.turn().await;
    assert_eq!(got(&mut rx), [1]);
    let mut late = s.subscribe(2, 1, 8);
    s.turn().await;
    s.subscribe_over(&tx, only("s.*"), 1, 1);
    s.turn().await;
    s.acks(1, 1, 1);
    s.unsubscribe(1, 1, narrow);
    s.turn().await;
    got(&mut late).into_iter().for_each(|seq| s.acks(2, 1, seq));
    s.turn().await;
    assert_eq!(got(&mut rx), [2]);
}

/// Its own copy went to an heir while it was away. The heir left without an
/// ack, and it was told that it had had it.
#[tokio::test]
async fn what_an_heir_leaves_goes_back_to_whose_it_was() {
    let mut s = Shard::new(0);
    s.consumer(1, 10, AckPolicy::Explicit);
    let mut first = s.subscribe_to(only("s.a"), 1, 1, 8);
    s.publish(1);
    s.turn().await;
    assert_eq!(got(&mut first), [1]);
    s.disconnect(1);
    let mut heir = s.subscribe(2, 1, 8);
    while s.turn().await == Next::Again {}
    assert_eq!(got(&mut heir), [1]);
    let mut back = s.subscribe_to(only("s.a"), 3, 1, 8);
    s.turn().await;
    assert_eq!(got(&mut back), [0u64; 0]);
    s.disconnect(2);
    s.turn().await;
    assert_eq!(got(&mut back), [1]);
}

/// The heir left message 1 behind. A slow one with the same filter still had to
/// read it, so the heir's place was forgotten, and then the slow one left too.
#[tokio::test]
async fn what_an_heir_leaves_is_kept_until_its_twin_has_read_it() {
    let mut s = Shard::new(0);
    s.consumer(1, 10, AckPolicy::Explicit);
    let (tx, _slow) = channel(1);
    s.subscribe_over(&tx, vec![], 1, 1);
    tx.try_send(Bytes::new()).unwrap();
    let mut first = s.subscribe_to(only("s.a"), 2, 1, 8);
    s.publish(1);
    s.turn().await;
    assert_eq!(got(&mut first), [1]);
    let mut heir = s.subscribe(3, 1, 8);
    s.disconnect(2);
    while s.turn().await == Next::Again {}
    assert_eq!(got(&mut heir), [1]);
    s.disconnect(3);
    s.sweep();
    let mut last = s.subscribe(4, 1, 8);
    s.disconnect(1);
    while s.turn().await == Next::Again {}
    assert_eq!(got(&mut last), [1]);
}

/// The same, but the twin had read it: that copy is the one the heir took.
#[tokio::test]
async fn what_an_heir_leaves_is_kept_from_whose_it_was() {
    let mut s = Shard::new(0);
    s.consumer(1, 10, AckPolicy::Explicit);
    let mut first = s.subscribe(1, 1, 8);
    s.publish(2);
    s.turn().await;
    assert_eq!(got(&mut first), [1, 2]);
    s.acks(1, 1, 2);
    let mut heir = s.subscribe(2, 1, 8);
    s.disconnect(1);
    while s.turn().await == Next::Again {}
    assert_eq!(got(&mut heir), [1]);
    s.disconnect(2);
    let (tx, mut back) = channel(1);
    s.subscribe_over(&tx, vec![], 3, 1);
    tx.try_send(Bytes::new()).unwrap();
    s.turn().await;
    s.sweep();
    back.try_recv().unwrap();
    while s.turn().await == Next::Again {}
    assert_eq!(got(&mut back), [1]);
}

/// The socket had one copy for both and there was credit for one. That one left
/// without an ack.
#[tokio::test]
async fn a_shared_copy_that_nobody_acked_goes_to_the_one_without_credit() {
    let mut s = Shard::new(0);
    s.consumer(1, 1, AckPolicy::Explicit);
    let (tx, mut rx) = channel(8);
    let first = s.subscribe_over(&tx, vec![], 1, 1);
    s.subscribe_over(&tx, vec![], 1, 1);
    s.publish(1);
    s.turn().await;
    assert_eq!(got(&mut rx), [1]);
    s.unsubscribe(1, 1, first);
    while s.turn().await == Next::Again {}
    assert_eq!(got(&mut rx), [1]);
    s.acks(1, 1, 1);
    assert_eq!(s.w.counters.consumer_inflight(1), 0);
}

/// The same, but the other one has no room for a while. It was given message 3
/// itself, not 2.
#[tokio::test]
async fn a_shared_copy_that_nobody_acked_is_kept_for_the_one_without_credit() {
    let mut s = Shard::new(0);
    s.consumer(1, 3, AckPolicy::Explicit);
    let (tx, mut rx) = channel(1);
    let first = s.subscribe_over(&tx, vec![], 1, 1);
    s.subscribe_over(&tx, vec![], 1, 1);
    s.publish(2);
    s.turn().await;
    // Both owe one for message 1.
    (0..2).for_each(|_| s.acks(1, 1, 1));
    s.publish(1);
    got(&mut rx);
    s.turn().await;
    assert_eq!(got(&mut rx), [3]);
    tx.try_send(Bytes::new()).unwrap();
    s.unsubscribe(1, 1, first);
    s.turn().await;
    s.sweep();
    rx.try_recv().unwrap();
    while s.turn().await == Next::Again {}
    assert_eq!(got(&mut rx), [2]);
}

/// The same, but the other one was away, and stepped over it when it was back.
#[tokio::test]
async fn a_copy_for_a_sibling_that_nobody_acked_goes_to_who_stepped_over_it() {
    let mut s = Shard::new(0);
    s.consumer(1, 10, AckPolicy::Explicit);
    let (tx, mut rx) = channel(8);
    let wide = s.subscribe_over(&tx, only("s.*"), 1, 1);
    let narrow = s.subscribe_over(&tx, only("s.a"), 1, 1);
    s.turn().await;
    s.unsubscribe(1, 1, narrow);
    s.publish(1);
    s.turn().await;
    assert_eq!(got(&mut rx), [1]);
    s.subscribe_over(&tx, only("s.a"), 1, 1);
    s.turn().await;
    assert_eq!(got(&mut rx), [0u64; 0]);
    s.unsubscribe(1, 1, wide);
    while s.turn().await == Next::Again {}
    assert_eq!(got(&mut rx), [1]);
}

/// The same, but both left with their socket, and one comes back on another.
#[tokio::test]
async fn a_shared_copy_that_nobody_acked_goes_to_the_one_that_comes_back() {
    let mut s = Shard::new(0);
    s.consumer(1, 1, AckPolicy::Explicit);
    let (tx, mut rx) = channel(8);
    s.subscribe_over(&tx, only("s.*"), 1, 1);
    s.subscribe_over(&tx, only("s.a"), 1, 1);
    s.publish(1);
    s.turn().await;
    assert_eq!(got(&mut rx), [1]);
    s.disconnect(1);
    s.turn().await;
    let mut back = s.subscribe_to(only("s.a"), 2, 1, 8);
    while s.turn().await == Next::Again {}
    assert_eq!(got(&mut back), [1]);
}

/// What another socket was sent is not for the one without credit, and is still
/// there when that one is back.
#[tokio::test]
async fn a_copy_of_another_socket_waits_for_it() {
    let mut s = Shard::new(0);
    s.consumer(1, 2, AckPolicy::Explicit);
    let (tx, mut rx) = channel(8);
    s.subscribe_over(&tx, only("s.*"), 1, 1);
    let mut away = s.subscribe_to(only("s.a"), 2, 1, 8);
    s.subscribe_over(&tx, vec![], 1, 1);
    s.publish(1);
    s.turn().await;
    assert_eq!((got(&mut rx), got(&mut away)), (vec![1], vec![1]));
    s.disconnect(2);
    s.turn().await;
    let mut back = s.subscribe_to(only("s.a"), 3, 1, 8);
    s.turn().await;
    assert_eq!((got(&mut rx), got(&mut back)), (vec![], vec![1]));
}

/// The writer has room for one frame, and all five fit into that one.
#[tokio::test]
async fn what_the_subscriptions_of_a_socket_owe_rides_in_one_frame() {
    let mut s = Shard::new(0);
    s.consumer(1, 100, AckPolicy::Explicit);
    let (tx, mut rx) = channel(1);
    let subjects = ["s.1", "s.2", "s.3", "s.4", "s.5"];
    for subject in subjects {
        s.subscribe_over(&tx, only(subject), 1, 1);
    }
    s.publish_each(&subjects);
    s.turn().await;
    assert_eq!(got(&mut rx), [1, 2, 3, 4, 5]);
    (1..=5).for_each(|seq| s.nacks(1, 1, seq));
    s.turn().await;
    let mut again = got(&mut rx);
    again.sort_unstable();
    assert_eq!(again, [1, 2, 3, 4, 5]);
}

/// More of them left than places are kept. The one that stayed had stepped over
/// what they were given.
#[tokio::test]
async fn what_many_left_is_given_to_who_stays() {
    const MANY: u64 = 100;
    let mut s = Shard::new(0);
    s.consumer(1, 1000, AckPolicy::Explicit);
    for n in 1..=MANY {
        let subject = format!("s.{n}");
        let mut own = s.subscribe_to(only(&subject), n, 1, 8);
        s.publish_each(&[&subject]);
        s.turn().await;
        assert_eq!(got(&mut own), [n]);
    }
    let (tx, mut stays) = channel(1);
    s.subscribe_over(&tx, vec![], MANY + 1, 1);
    s.turn().await;
    assert_eq!(got(&mut stays), [0u64; 0]);
    tx.try_send(Bytes::new()).unwrap();
    (1..=MANY).for_each(|n| s.disconnect(n));
    s.turn().await;
    s.sweep();
    stays.try_recv().unwrap();
    let mut given = Vec::new();
    for _ in 0..2 * MANY {
        s.turn().await;
        given.extend(got(&mut stays));
    }
    given.sort_unstable();
    assert_eq!(given, (1..=MANY).collect::<Vec<_>>());
}

/// Both had a copy of their own and are gone. Whoever takes over is given each,
/// and acks once.
#[tokio::test]
async fn the_heir_of_two_has_its_whole_window_again() {
    let mut s = Shard::new(0);
    s.consumer(1, 4, AckPolicy::Explicit);
    let mut two = [1, 2].map(|conn| s.subscribe_to(only("s.a"), conn, 1, 8));
    s.publish(2);
    s.turn().await;
    assert_eq!(two.each_mut().map(got), [[1, 2], [1, 2]]);
    s.disconnect(1);
    s.disconnect(2);
    let mut heir = s.subscribe(3, 1, 8);
    let mut taken = Vec::new();
    for _ in 0..3 {
        s.turn().await;
        taken.extend(got(&mut heir).into_iter().map(|seq| s.w.handle_ack(ack(3, ConsumerId(1), seq))));
    }
    assert_eq!(taken, [1, 1, 0, 0]);
    assert_eq!(s.w.counters.consumer_inflight(1), 0);
}
