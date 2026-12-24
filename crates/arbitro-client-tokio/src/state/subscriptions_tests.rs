use super::*;
use arbitro_proto::v2::cold::MAX_COLD_BODY_BYTES;
use arbitro_proto::v2::header::HEADER_SIZE;
use arbitro_proto::validate::MAX_SUBJECT_LEN;
use std::cell::Cell;
use tokio::sync::mpsc::error::TryRecvError;

fn table() -> Subscriptions {
    Subscriptions::new(Arc::new(Backlog::new(1 << 20)))
}

/// How many subscriptions there are, and of how many consumers.
fn sizes(s: &Subscriptions) -> (usize, usize) {
    let g = s.inner.read().unwrap();
    (g.by_sub.len(), g.by_consumer.len())
}

/// The subscriptions one entry goes to, or `None` for an unknown one.
fn targets(s: &Subscriptions, sub_id: u32, subject: &[u8]) -> Option<Vec<u32>> {
    let routes = s.routes();
    let route = routes.get(sub_id)?;
    Some(route.targets(subject).map(Subscription::id).collect())
}

fn reg(consumer_id: u32, subscription_id: u32, filter: &[u8]) -> Registration {
    Registration {
        request: Subscribe {
            consumer_id,
            subscription_id,
            filters: vec![filter.to_vec()],
        },
        stream_id: 1,
        dedup: None,
        opened_by: 0,
    }
}

/// The batches a reconnect sends, each with its `seq`. The first one is 100.
fn replay(s: &Subscriptions) -> Vec<(u64, Vec<Subscribe>)> {
    let seq = Cell::new(99);
    let next = || {
        seq.set(seq.get() + 1);
        seq.get()
    };
    let frames = s.replay_frames(next, |_| false);
    let bodies = frames.iter().map(|f| SubscribeBatch::decode_body(&f[HEADER_SIZE..]).unwrap());
    (100..).zip(bodies.map(|b| b.entries)).collect()
}

#[test]
fn siblings_coexist_and_each_keeps_its_channel() {
    let s = table();
    let mut a = s.register(reg(7, 1, b"orders.*"));
    let mut b = s.register(reg(7, 2, b"payments.*"));
    let mut c = s.register(reg(7, 3, b""));
    s.set_fanout(7, true);
    assert_eq!(sizes(&s), (3, 1), "three routes, one consumer");

    // A copy arrives stamped with sub 3; fanout gives it to whoever
    // matches, not to whoever the broker happened to stamp.
    assert_eq!(s.routes().get(3).map(|r| r.consumer.stream_id), Some(1));
    assert_eq!(
        targets(&s, 3, b"orders.created"),
        Some(vec![1, 3]),
        "orders.* and the catch-all, not payments.*"
    );

    // Every channel is live — the old registry overwrote the first two.
    assert!(a.try_recv().is_err() && b.try_recv().is_err() && c.try_recv().is_err());
}

#[test]
fn queue_mode_delivers_only_to_the_named_subscription() {
    let s = table();
    s.register(reg(7, 1, b"orders.*"));
    s.register(reg(7, 2, b""));

    assert_eq!(
        targets(&s, 2, b"orders.created"),
        Some(vec![2]),
        "the broker already chose; the client must not second-guess it"
    );
}

/// The mode is the consumer's, and known since its first reply. While a new
/// sibling waits for its own, the others go on getting every copy.
#[test]
fn a_new_sibling_does_not_change_the_mode() {
    let s = table();
    s.register(reg(7, 1, b""));
    s.set_fanout(7, true);
    s.register(reg(7, 2, b""));
    assert_eq!(targets(&s, 2, b"orders.created"), Some(vec![1, 2]));
}

/// The last one takes the place of the one that goes, and is still found.
#[test]
fn removing_one_subscription_leaves_the_others() {
    let s = table();
    for id in 1..=4 {
        s.register(reg(7, id, b""));
    }
    assert_eq!(s.remove(2), Some(7));
    assert_eq!(s.remove(2), None);
    assert_eq!(sizes(&s), (3, 1));
    assert_eq!(targets(&s, 2, b"a.x"), None);
    for id in [1, 3, 4] {
        assert_eq!(targets(&s, id, b"a.x"), Some(vec![id]));
    }
}

#[test]
fn last_subscription_out_takes_the_consumer_with_it() {
    let s = table();
    s.register(reg(7, 1, b""));
    s.remove(1);
    assert_eq!(sizes(&s), (0, 0), "no consumer left behind");
}

#[test]
fn dropping_a_consumer_erases_every_route_under_it() {
    let s = table();
    s.register(reg(7, 1, b"a.*"));
    s.register(reg(7, 2, b"b.*"));
    s.register(reg(8, 3, b""));

    s.remove_consumer(7);
    assert_eq!(sizes(&s), (1, 1), "only consumer 8 survives");
    assert_eq!(targets(&s, 1, b"a.x"), None);
    assert_eq!(targets(&s, 3, b"anything"), Some(vec![3]));
}

#[test]
fn re_registering_replaces_instead_of_accumulating() {
    let s = table();
    let mut first = s.register(reg(7, 1, b"a.*"));
    s.register(reg(7, 1, b"b.*"));
    s.set_fanout(7, true);
    assert_eq!(sizes(&s), (1, 1));

    // The replaced channel is closed, not orphaned in the map.
    assert!(matches!(first.try_recv(), Err(TryRecvError::Disconnected)));

    assert_eq!(targets(&s, 1, b"b.x"), Some(vec![1]), "the new filter is live");
    assert_eq!(targets(&s, 1, b"a.x"), Some(vec![]), "the old filter is gone");
}

#[test]
fn unknown_subscription_routes_nowhere() {
    let s = table();
    assert_eq!(targets(&s, 99, b"x"), None);
}

/// One frame for each used to cost the broker 2 s with 5,000 of them.
#[test]
fn a_reconnect_asks_for_all_of_them_in_batches() {
    let s = table();
    let count = 2 * REPLAY_BATCH as u32 + 1;
    for id in 1..=count {
        s.register(reg(id % 3, id, b"a.*"));
    }
    let batches = replay(&s);
    assert_eq!(batches.len(), 3);
    let mut again: Vec<u32> = Vec::new();
    for (seq, entries) in batches {
        let ids: Vec<u32> = entries.iter().map(|e| e.subscription_id).collect();
        // A refusal of the whole frame is of these and no others.
        assert_eq!(s.opened_by(seq), ids);
        assert!(entries.iter().all(|e| e.consumer_id == e.subscription_id % 3));
        assert!(entries.iter().all(|e| e.filters == [b"a.*"]));
        again.extend(ids);
    }
    again.sort_unstable();
    assert!(again.into_iter().eq(1..=count));
}

/// The broker refuses a longer body, and every subscription in it would end.
#[test]
fn a_batch_of_the_longest_filters_fits_in_a_body() {
    let s = table();
    let longest = [b'z'; MAX_SUBJECT_LEN];
    for id in 0..REPLAY_BATCH as u32 {
        s.register(reg(u32::MAX, u32::MAX - id, &longest));
    }
    let frames = s.replay_frames(|| 1, |_| false);
    assert_eq!(frames.len(), 1);
    assert!(frames[0].len() - HEADER_SIZE <= MAX_COLD_BODY_BYTES);
}
