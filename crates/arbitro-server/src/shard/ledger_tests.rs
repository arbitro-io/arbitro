use super::*;
use crate::shard::place::filters;

const FANOUT: Addressee = Addressee::Consumer(ConsumerId(1));
const GROUP: Addressee = Addressee::Queue(QueueId(1));

fn asked(filter: &str) -> Filters {
    match filter {
        "" => filters(vec![]),
        one => filters(vec![one.as_bytes().to_vec()]),
    }
}

fn reader(addressee: Addressee, filter: &str, end: u64) -> Reader {
    Reader {
        addressee,
        filters: asked(filter),
        acks: true,
        origin: 1,
        end,
    }
}

fn start(l: &Ledger, id: PlaceId) -> u64 {
    l.defs().iter().find(|d| d.id == id).expect("a live place").start
}

/// Up to where what this reader asked for is finished.
fn floor(l: &Ledger, binding: u32) -> u64 {
    let id = l.place_of(BindingId(binding)).expect("a reader");
    let def = l.defs().into_iter().find(|d| d.id == id).expect("a live place");
    let slice = Slice {
        filters: def.filters,
        origin: def.origin,
    };
    l.progress(def.addressee)[&slice]
}

#[test]
fn a_reconnect_goes_on_at_the_place_it_left() {
    let mut l = Ledger::default();
    let first = l.join(BindingId(1), reader(FANOUT, "", 1));
    assert!(l.given(first, 1..=5));
    l.finish(first, 1);
    assert_eq!(floor(&l, 1), 1);
    l.leave(BindingId(1));
    let again = l.join(BindingId(2), reader(FANOUT, "", 6));
    assert_eq!(again, first);
    for seq in 2..=5 {
        l.finish(again, seq);
    }
    assert_eq!(floor(&l, 2), 5, "nothing given is unfinished");
}

#[test]
fn an_unfinished_message_holds_the_floor_and_nothing_else_does() {
    let mut l = Ledger::default();
    let p = l.join(BindingId(1), reader(FANOUT, "a", 1));
    l.given(p, [10, 20, 30].into_iter());
    l.finish(p, 10);
    l.finish(p, 30);
    assert_eq!(floor(&l, 1), 19);
    l.finish(p, 20);
    assert_eq!(floor(&l, 1), 30);
    l.finish(p, 20);
    assert_eq!(floor(&l, 1), 30, "a second ack changes nothing");
}

#[test]
fn a_group_shares_a_place_and_a_fanout_does_not() {
    let mut l = Ledger::default();
    let a = l.join(BindingId(1), reader(GROUP, "", 1));
    let b = l.join(BindingId(2), reader(GROUP, "", 1));
    assert_eq!(a, b);
    let later = Reader {
        origin: 50,
        ..reader(GROUP, "", 50)
    };
    let c = l.join(BindingId(3), later);
    assert_ne!(c, a, "a member that may not have the oldest");
    let d = l.join(BindingId(4), reader(FANOUT, "", 1));
    let e = l.join(BindingId(5), reader(FANOUT, "", 1));
    assert_ne!(d, e);
}

#[test]
fn a_place_begins_after_what_a_wider_one_finished() {
    let mut l = Ledger::default();
    let wide = l.join(BindingId(1), reader(FANOUT, "", 1));
    l.given(wide, 1..=9);
    for seq in 1..=6 {
        l.finish(wide, seq);
    }
    let narrow = l.join(BindingId(2), reader(FANOUT, "a.>", 10));
    assert_eq!(start(&l, narrow), 7);

    let mut l = Ledger::default();
    let narrow = l.join(BindingId(1), reader(FANOUT, "a.>", 1));
    l.given(narrow, 1..=9);
    for seq in 1..=9 {
        l.finish(narrow, seq);
    }
    let wide = l.join(BindingId(2), reader(FANOUT, "", 10));
    assert_eq!(start(&l, wide), 1, "the narrow one was never given the rest");
}

/// A place steps over what a sibling has. Were that not counted, a restart
/// would take it for finished.
#[test]
fn what_a_sibling_has_open_holds_the_floor_of_an_overlapping_filter() {
    let mut l = Ledger::default();
    let left = l.join(BindingId(1), reader(GROUP, "a.*", 1));
    let wide = l.join(BindingId(2), reader(GROUP, "", 1));
    let apart = l.join(BindingId(3), reader(GROUP, "b", 1));
    l.given(left, std::iter::once(4));
    for (place, seq) in [(wide, 5), (apart, 6)] {
        l.given(place, std::iter::once(seq));
        l.finish(place, seq);
    }
    assert_eq!(floor(&l, 2), 3);
    assert_eq!(floor(&l, 3), 6, "no subject is both");
    l.finish(left, 4);
    assert_eq!(floor(&l, 2), 5);
}

/// The client drops what it remembers of its acks up to the cursor.
#[test]
fn the_cursor_is_held_by_what_is_open_and_not_by_a_place_nobody_writes_to() {
    let mut l = Ledger::default();
    let rare = l.join(BindingId(1), reader(FANOUT, "rare", 1));
    let busy = l.join(BindingId(2), reader(FANOUT, "busy", 1));
    l.given(rare, std::iter::once(2));
    l.given(busy, 3..=9);
    (3..=9).for_each(|seq| l.finish(busy, seq));
    assert_eq!(l.cursor(FANOUT), 1);
    l.finish(rare, 2);
    assert_eq!(l.cursor(FANOUT), 9);
}

/// "b" may have had something in flight that the client did and could not ack.
#[test]
fn after_a_restart_the_cursor_waits_for_the_filter_that_got_least_far() {
    let mut l = Ledger::default();
    let known = [("a", 50), ("b", 30)].map(|(filter, done)| {
        let filters = asked(filter);
        (Slice { filters, origin: 1 }, done)
    });
    l.recall(FANOUT, known.into_iter().collect());
    assert_eq!(l.cursor(FANOUT), 30);
    let b = l.join(BindingId(1), reader(FANOUT, "b", 1));
    l.given(b, std::iter::once(60));
    assert_eq!(l.cursor(FANOUT), 50, "\"a\" may get something from 51 on");
    let a = l.join(BindingId(2), reader(FANOUT, "a", 1));
    l.given(a, std::iter::once(55));
    l.finish(a, 55);
    assert_eq!(l.cursor(FANOUT), 59);
}

#[test]
fn only_who_got_further_is_said_to_have_moved() {
    let mut l = Ledger::default();
    let p = l.join(BindingId(1), reader(FANOUT, "", 1));
    l.given(p, 1..=3);
    l.finish(p, 2);
    assert!(!l.has_moved(), "1 is still open");
    l.finish(p, 1);
    assert_eq!(l.take_moved(), [FANOUT]);
    assert!(!l.has_moved());
}

#[test]
fn after_a_restart_each_filter_goes_on_where_it_was() {
    let mut l = Ledger::default();
    assert!(!l.knows(GROUP));
    let slice = |filter| Slice {
        filters: asked(filter),
        origin: 1,
    };
    let known = [("a", 50), ("b", 80)].map(|(f, done)| (slice(f), done));
    l.recall(GROUP, known.into_iter().collect());
    assert!(l.knows(GROUP));
    let b = l.join(BindingId(1), reader(GROUP, "b", 100));
    let a = l.join(BindingId(2), reader(GROUP, "a", 100));
    let c = l.join(BindingId(3), reader(GROUP, "c", 100));
    assert_eq!((start(&l, a), start(&l, b), start(&l, c)), (51, 81, 1));
    assert_eq!(l.defs().len(), 3);
}

/// Two instances of one consumer. The one that comes back is not given what
/// the other finished meanwhile.
#[test]
fn an_instance_does_not_take_up_a_place_another_went_past() {
    let mut l = Ledger::default();
    let first = l.join(BindingId(1), reader(FANOUT, "", 1));
    let second = l.join(BindingId(2), reader(FANOUT, "", 1));
    l.leave(BindingId(1));
    l.given(second, 1..=9);
    for seq in 1..=9 {
        l.finish(second, seq);
    }
    let back = l.join(BindingId(3), reader(FANOUT, "", 10));
    assert_ne!(back, first);
    assert_eq!(start(&l, back), 10);
}

#[test]
fn a_recycled_slot_ignores_news_of_the_place_before() {
    let mut l = Ledger::default();
    let old = l.join(BindingId(1), reader(FANOUT, "", 1));
    l.leave(BindingId(1));
    l.forget_consumer(ConsumerId(1));
    let new = l.join(BindingId(2), reader(FANOUT, "", 1));
    assert_eq!(new.slot, old.slot);
    assert!(!l.given(old, 1..=3));
    assert_eq!(floor(&l, 2), 0);
}

#[test]
fn a_fire_and_forget_subscription_leaves_nothing_behind() {
    let mut l = Ledger::default();
    let who = Reader {
        acks: false,
        ..reader(FANOUT, "", 1)
    };
    l.join(BindingId(1), who);
    l.leave(BindingId(1));
    assert!(l.defs().is_empty());
    assert!(!l.knows(FANOUT));
}

#[test]
fn a_sweep_forgets_twins_and_the_places_past_the_cap() {
    let mut l = Ledger::default();
    let left = l.join(BindingId(1), reader(FANOUT, "", 1));
    l.given(left, std::iter::once(3));
    l.join(BindingId(2), reader(FANOUT, "", 5));
    for n in 0..100 {
        let p = l.join(BindingId(10 + n), reader(GROUP, &format!("s.{n}"), 1));
        l.given(p, std::iter::once(u64::from(n) + 1));
        l.leave(BindingId(10 + n));
    }
    l.leave(BindingId(1));
    assert!(!l.sweep(), "news about them may still be on its way");
    assert!(l.sweep());
    let count = |l: &Ledger, a| l.defs().iter().filter(|d| d.addressee == a).count();
    assert_eq!(count(&l, GROUP), VACANT_CAP);
    assert!(l.defs().iter().all(|d| d.filters != asked("s.0")), "the furthest stay");
    assert_eq!(count(&l, FANOUT), 2, "3 was given to nobody else");
    l.finish(left, 3);
    assert!(l.sweep());
    assert_eq!(count(&l, FANOUT), 1);
    l.keep_queues(|_| false);
    assert_eq!(l.defs().len(), 1);
}
