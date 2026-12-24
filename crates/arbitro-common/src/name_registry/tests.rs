use super::*;
use crate::progress::{Done, Slice};

const S0: StreamId = StreamId(0);
const S1: StreamId = StreamId(1);

/// A stream whose name nobody asks for.
fn stream(r: &NameRegistry, wire_id: u32) -> (StreamId, bool) {
    r.get_or_create_stream_named(wire_id, b"some")
}

fn checked(r: &NameRegistry, wire_id: u32, filter: &[u8]) -> Result<(StreamId, bool), &'static str> {
    r.get_or_create_stream_checked(
        wire_id,
        b"some",
        filter,
        |asked, claimed| if claimed.contains(&asked) { Err("claimed") } else { Ok(()) },
        |asked, held| if asked == held { Ok(()) } else { Err("moved") },
    )
}

/// AUDIT N-18. One panic while the registry lock was held poisoned the
/// std Mutex, and every later call — every create, subscribe and ack
/// path that touches the registry — panicked on `expect("poisoned")`.
#[test]
fn a_panic_under_the_lock_does_not_take_the_registry_down() {
    let r = NameRegistry::new();
    let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        r.with_inner_swap(|_| panic!("a bug while holding the lock"));
    }));
    let survived = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| stream(&r, 7)));
    assert!(survived.is_ok(), "the registry stayed unusable after one panic under its lock");
}

#[test]
fn m7_another_name_with_the_same_hash_is_told() {
    let r = NameRegistry::new();
    let wire = 0xC0FF_EE00;
    assert_eq!(r.get_or_create_stream_named(wire, b"alpha"), (S0, true));
    assert_eq!(r.get_or_create_stream_named(wire, b"alpha"), (S0, false));
    let collision = StreamId(NameRegistry::STREAM_COLLISION_SENTINEL);
    assert_eq!(r.get_or_create_stream_named(wire, b"beta"), (collision, false));
    assert_eq!(stream(&r, 0x1), (S1, true), "it took no id");
    assert_eq!(r.stream_name(S0).as_deref(), Some(&b"alpha"[..]));
}

#[test]
fn streams_translate_wire_to_sequential_and_back() {
    let r = NameRegistry::new();
    // Two arbitrary 32-bit hash values such as wire_hash_32 would produce.
    let (a, b) = (0xDEAD_BEEF, 0x1234_5678);
    assert_eq!(stream(&r, a), (S0, true));
    assert_eq!(stream(&r, b), (S1, true));
    assert_eq!(stream(&r, a), (S0, false));
    assert_eq!([r.stream_seq(a), r.stream_seq(b), r.stream_seq(0xCAFE)], [Some(S0), Some(S1), None]);
    assert_eq!([r.stream_wire(S0), r.stream_wire(S1)], [Some(a), Some(b)]);
}

/// ROB-29: a freed id is given out again, with another generation.
#[test]
fn a_stream_that_is_gone_leaves_its_id_and_nothing_else() {
    let r = NameRegistry::new();
    checked(&r, 0x1, b"a.>").unwrap();
    stream(&r, 0x2);
    let quota = StreamQuota { max_msgs: 5, ..StreamQuota::default() };
    r.set_stream_settings(S0, 1_000, 3, quota);
    let before = r.stream_generation(S0).unwrap();
    assert_eq!(r.remove_stream(0x1), Some(S0));
    assert_eq!((r.stream_wire(S0), r.stream_seq(0x1)), (None, None));

    assert_eq!(checked(&r, 0x3, b"a.>"), Ok((S0, true)), "nobody has its subjects");
    let rules = r.publish_rules(0x3).unwrap();
    assert_eq!((rules.window_ms, rules.quota.max_msgs, r.stream_replicas(S0)), (0, 0, 1));
    assert_ne!(r.stream_generation(S0), Some(before));
    assert!(!r.is_stream_current(S0, before));
    assert_eq!(stream(&r, 0x4), (StreamId(2), true));
}

#[test]
fn a_filter_is_checked_against_those_of_the_other_streams() {
    let r = NameRegistry::new();
    assert_eq!(checked(&r, 0x1, b"a.>"), Ok((S0, true)));
    assert_eq!(checked(&r, 0x2, b"a.>"), Err("claimed"));
    assert_eq!(r.stream_seq(0x2), None);
    assert_eq!(checked(&r, 0x1, b"a.>"), Ok((S0, false)));
    assert_eq!(checked(&r, 0x1, b"b.>"), Err("moved"));
    assert_eq!(r.stream_filter(S0), b"a.>");
}

#[test]
fn a_stream_is_published_to_by_its_settings() {
    let r = NameRegistry::new();
    stream(&r, 0x1);
    let quota = StreamQuota { max_msgs: 5, max_bytes: 0, discard: 1 };
    r.set_stream_settings(S0, u32::MAX, 0, quota);
    let rules = r.publish_rules(0x1).unwrap();
    assert_eq!(rules.window_ms, NameRegistry::MAX_IDEMPOTENCY_WINDOW_MS);
    assert_eq!((rules.stream, rules.quota.max_msgs, rules.quota.discard), (S0, 5, 1));
    assert_eq!(r.stream_replicas(S0), 1);
}

#[test]
fn queue_groups_share_one_id_per_stream_group_pair() {
    let r = NameRegistry::new();
    let workers = r.get_or_create_queue(S0, b"workers").unwrap();
    assert_eq!(r.get_or_create_queue(S0, b"workers"), Some(workers));
    assert_ne!(r.get_or_create_queue(S1, b"workers"), Some(workers));
    assert_ne!(r.get_or_create_queue(S0, b"audit"), Some(workers));
}

#[test]
fn a_queue_is_there_as_long_as_a_consumer_holds_it() {
    let r = NameRegistry::new();
    let (c, _) = r.get_or_create_consumer(S0, b"alice");
    let q = r.get_or_create_queue(S0, b"workers").unwrap();
    r.set_consumer_queue(c, q);
    assert_eq!(r.consumer_queue(c), Some(q));
    r.remove_consumer(S0, b"alice");
    assert_eq!(r.consumer_queue(c), None);
    assert_eq!(r.get_or_create_queue(S1, b"others"), Some(q), "its id is free");
}

#[test]
fn consumers_are_sequential_by_stream_name() {
    let r = NameRegistry::new();
    assert_eq!(r.get_or_create_consumer(S0, b"alice"), (ConsumerId(1), true));
    assert_eq!(r.get_or_create_consumer(S0, b"bob"), (ConsumerId(2), true));
    assert_eq!(r.get_or_create_consumer(S0, b"alice"), (ConsumerId(1), false));
    assert_eq!(r.consumer_id(S0, b"alice"), Some(ConsumerId(1)));
    // GAP-6: same name on a different stream → different ConsumerId.
    assert_eq!(r.get_or_create_consumer(S1, b"alice"), (ConsumerId(3), true));
    assert_eq!(r.remove_consumer_by_id(ConsumerId(2)).as_deref(), Some(&b"bob"[..]));
    assert_eq!(r.consumer_id(S0, b"bob"), None);
}

#[test]
fn consumers_are_found_by_stream_and_the_other_way_round() {
    let r = NameRegistry::new();
    let of = |name: &[u8], stream| {
        let (id, _) = r.get_or_create_consumer(stream, name);
        assert_eq!(r.consumer_stream(id), None, "not before it is complete");
        r.set_consumer_stream(id, stream);
        id
    };
    let (alice, bob, carol) = (of(b"alice", S0), of(b"bob", S1), of(b"carol", S0));
    assert_eq!(r.consumers_for_stream(S0), [alice, carol]);
    assert_eq!(r.consumer_stream(bob), Some(S1));
    assert_eq!(r.consumer_stream(ConsumerId(999)), None);

    r.set_consumer_filter(alice, b"a.>");
    r.set_consumer_filter(carol, b"c.>");
    assert_eq!(r.sibling_consumer_filters(S0, alice), [b"c.>"]);
}

/// ROB-29: consumer slots are recycled via `IdPool` after delete,
/// with a generation bump preventing stale-ID reuse.
#[test]
fn consumer_slot_recycled_after_delete_with_generation_bump() {
    let r = NameRegistry::new();
    let (alice, _) = r.get_or_create_consumer(S0, b"alice");
    r.get_or_create_consumer(S0, b"bob");
    r.set_consumer_filter(alice, b"a.>");
    let before = r.consumer_generation(alice).unwrap();
    assert!(r.is_consumer_current(alice, before));

    r.remove_consumer(S0, b"alice");
    assert_eq!(r.get_or_create_consumer(S0, b"carol"), (alice, true));
    let after = r.consumer_generation(alice).unwrap();
    assert!(r.is_consumer_current(alice, after) && !r.is_consumer_current(alice, before));
    assert!(r.consumer_filter(alice).is_empty());
}

/// AUDIT R-03. Every QueueId indexes a fixed `SLOT_COUNT` slice in the
/// server's counters, so the registry must never mint one past it —
/// a fresh `(stream, group)` per job is enough to get there.
#[test]
fn queue_ids_stay_inside_the_slot_space() {
    let r = NameRegistry::new();
    let group = |i: u32| r.get_or_create_queue(S0, format!("job-{i}").as_bytes());
    let ids: Vec<_> = (0..=NameRegistry::MAX_SLOT_COUNT).map(group).collect();
    assert!(ids.iter().flatten().all(|id| id.0 < NameRegistry::MAX_SLOT_COUNT));
    assert!(ids.contains(&None), "past capacity the registry must refuse, not wrap");
    assert_eq!(group(0), ids[0], "a group that has an id keeps it");
}

#[test]
fn a_connection_has_the_subscriptions_it_may_have() {
    let r = NameRegistry::new();
    r.set_max_subscriptions_per_conn(2);
    let (one, other) = (ConsumerId(1), ConsumerId(2));
    let (a, new) = r.resolve_subscription(10, 1, one).unwrap();
    assert!(new);
    assert_eq!(r.resolve_subscription(10, 1, one), Ok((a, false)));
    assert_eq!(r.resolve_subscription(10, 1, other), Err(SubscriptionRefused::Taken));
    let (b, _) = r.resolve_subscription(10, 2, other).unwrap();
    assert_eq!(r.resolve_subscription(10, 3, one), Err(SubscriptionRefused::TooMany));
    let (elsewhere, _) = r.resolve_subscription(11, 1, one).unwrap();
    assert!(a != b && a != elsewhere && b != elsewhere);
    assert_eq!((r.subscription_for(10, 1, one), r.subscription_for(10, 1, other)), (Some(a), None));

    r.drop_consumer_subscriptions(10, one);
    let left = |conn, id, of| r.subscription_for(conn, id, of);
    assert_eq!((left(10, 1, one), left(10, 2, other)), (None, Some(b)));
    assert!(r.resolve_subscription(10, 3, one).is_ok(), "there is room again");
    r.drop_connection_subscriptions(10);
    assert_eq!((left(10, 2, other), left(11, 1, one)), (None, Some(elsewhere)));
}

fn progress(of: &[(&str, u64, &[u64])]) -> Progress {
    let slice = |filter: &str| Slice {
        filters: vec![filter.as_bytes().to_vec()].into(),
        origin: 1,
    };
    let done = |top, open: &[u64]| Done { top, open: open.to_vec() };
    of.iter().map(|&(filter, top, open)| (slice(filter), done(top, open))).collect()
}

#[test]
fn progress_goes_forward_and_ends_with_its_consumer() {
    let r = NameRegistry::new();
    let (id, _) = r.get_or_create_consumer(S0, b"c");
    r.set_consumer_progress(id, progress(&[("a", 5, &[])]));
    assert!(r.consumer_progress(id).is_empty(), "not a consumer yet");

    r.set_consumer_stream(id, S0);
    let known: [(&str, u64, &[u64]); 4] =
        [("a", 9, &[2]), ("b", 7, &[]), ("c", 7, &[3, 4]), ("gone", 1, &[])];
    for (slice, done) in progress(&known) {
        r.restore_consumer_progress(id, slice, done);
    }
    r.set_consumer_progress(id, progress(&[("a", 5, &[]), ("b", 8, &[6]), ("c", 7, &[4])]));
    let further: [(&str, u64, &[u64]); 3] = [("a", 9, &[2]), ("b", 8, &[6]), ("c", 7, &[4])];
    assert_eq!(r.consumer_progress(id), progress(&further));

    r.remove_consumer(S0, b"c");
    let (again, _) = r.get_or_create_consumer(S0, b"other");
    r.set_consumer_stream(again, S0);
    assert_eq!(again, id, "the id is recycled");
    assert!(r.consumer_progress(again).is_empty());
}
