use super::*;
use crate::shard::place::{admits, filters};
use arbitro_engine_v2::types::QueueId;

const A: Line = (ConnectionId(1), ConsumerId(1));
const B: Line = (ConnectionId(2), ConsumerId(1));
const GROUP: Addressee = Addressee::Queue(QueueId(1));
const ALONE: Addressee = Addressee::Consumer(ConsumerId(1));

fn place(slot: u32, addressee: Addressee, filter: &str, start: u64) -> PlaceDef {
    let filter = if filter.is_empty() { vec![] } else { vec![filter.as_bytes().to_vec()] };
    PlaceDef {
        id: PlaceId { slot, birth: slot + 1 },
        addressee,
        filters: filters(filter),
        origin: 1,
        start,
        owed: [].into(),
        joined: 0,
        acks: true,
    }
}

/// Plan with the places in `full` out of room.
fn plan(p: &mut Positions, full: &[u32]) -> (Vec<u32>, Vec<(u64, u32)>) {
    let (mut owing, mut walking) = (Vec::new(), Vec::new());
    p.plan(100, |reader| !full.contains(&reader), &mut owing, &mut walking);
    (owing, walking)
}

#[test]
fn places_at_the_same_point_move_as_one() {
    let mut p = Positions::default();
    p.sync(&[place(0, ALONE, "a", 1), place(1, GROUP, "", 1)], &[(0, A), (1, B)]);
    assert_eq!(plan(&mut p, &[]), (vec![], vec![]));
    assert_eq!((p.tail(), p.in_step()), (1, 2));
    assert!(p.reads(0, 1, Walk::Tail) && p.reads(1, 1, Walk::Tail));
}

#[test]
fn one_without_room_stays_and_the_others_go_on() {
    let mut p = Positions::default();
    p.sync(&[place(0, ALONE, "", 1), place(1, GROUP, "", 1)], &[(0, A), (1, B)]);
    plan(&mut p, &[]);
    p.stop(0, 3);
    assert!(!p.reads(0, 4, Walk::Tail) && p.reads(1, 4, Walk::Tail));
    p.advance(Walk::Tail, 10, &[]);
    assert_eq!((p.tail(), p.in_step()), (10, 1));

    assert_eq!(plan(&mut p, &[0]).1, vec![], "still no room");
    let (_, walking) = plan(&mut p, &[]);
    assert_eq!(walking, vec![(3, 0)], "from where it stopped");
    assert!(p.reads(0, 3, Walk::From(3)) && !p.reads(1, 3, Walk::From(3)));
    p.advance(Walk::From(3), 10, &walking);
    assert_eq!(p.in_step(), 2, "caught up");
}

#[test]
fn with_nobody_in_step_the_tail_is_where_the_furthest_one_stands() {
    let mut p = Positions::default();
    p.sync(&[place(0, ALONE, "", 5), place(1, GROUP, "", 40)], &[(0, A), (1, B)]);
    let (_, walking) = plan(&mut p, &[]);
    assert_eq!((p.tail(), p.in_step()), (40, 1));
    assert_eq!(walking, vec![(5, 0)]);
}

#[test]
fn a_place_left_alone_keeps_its_point() {
    let mut p = Positions::default();
    let defs = [place(0, ALONE, "", 1), place(1, GROUP, "", 1)];
    p.sync(&defs, &[(0, A), (1, B)]);
    plan(&mut p, &[]);
    p.advance(Walk::Tail, 5, &[]);
    p.sync(&defs, &[(1, B)]);
    p.advance(Walk::Tail, 9, &[]);
    assert_eq!(p.at(0).next, Some(5));

    p.sync(&defs, &[(1, B), (0, A)]);
    assert_eq!(plan(&mut p, &[]).1, vec![(5, 0)]);
}

#[test]
fn a_reused_slot_is_a_new_place() {
    let mut p = Positions::default();
    p.sync(&[place(0, ALONE, "", 1)], &[(0, A)]);
    let old = p.at(0).def.id;
    let mut new = place(0, ALONE, "", 7);
    new.id.birth = 99;
    p.sync(&[new], &[(0, A)]);
    p.owe(old, 3);
    assert!(p.at(0).owed.is_empty());
    assert_eq!(p.at(0).next, Some(7));
}

#[test]
fn a_member_steps_over_what_another_was_given() {
    let mut p = Positions::default();
    p.sync(&[place(0, GROUP, "a.>", 1), place(1, GROUP, "a.x", 1)], &[(0, A), (1, B)]);
    plan(&mut p, &[]);
    p.stop(1, 4);
    p.advance(Walk::Tail, 6, &[]);
    assert!(p.covered(1, 1, 4, b"a.x"));
    assert!(!p.covered(1, 2, 4, b"b"), "the other one does not take those");
    assert!(!p.covered(1, 3, 6, b"a.x"), "nobody got there yet");
}

#[test]
fn a_late_subscription_gets_only_what_no_other_was_given() {
    let mut p = Positions::default();
    let mut late = place(1, ALONE, "", 1);
    late.joined = 10;
    p.sync(&[place(0, ALONE, "a", 20), late], &[(0, A), (1, B)]);
    assert!(p.covered(1, 1, 9, b"a"));
    assert!(!p.covered(1, 2, 9, b"b"), "nobody asked for it before");
    assert!(!p.covered(1, 3, 10, b"a"), "published after it joined: its own copy");
}

#[test]
fn one_socket_is_sent_one_copy() {
    let mut p = Positions::default();
    let defs = [place(0, ALONE, "", 1), place(1, ALONE, "a", 1)];
    p.sync(&defs, &[(0, A), (1, A)]);
    plan(&mut p, &[]);
    p.stop(1, 5);
    p.advance(Walk::Tail, 20, &[]);
    assert!(p.covered(1, 1, 5, b"a"));
    p.sync(&defs, &[(0, B), (1, A)]);
    assert!(!p.covered(1, 2, 5, b"a"));
    p.sync(&defs, &[(0, A), (1, A)]);
    assert!(!p.covered(1, 3, 5, b"a"), "from 20 on it is this socket again");
}

/// What `covered` says, asked of every place there is.
fn covered_by_any(p: &Positions, slot: u32, seq: u64, subject: &[u8]) -> bool {
    let me = p.at(slot);
    let missed = seq < me.def.joined;
    let anyone = me.def.addressee == GROUP || (me.def.acks && missed);
    let kin = p.slots.iter().flatten().filter(|k| k.def.addressee == me.def.addressee);
    let mut seen = kin
        .filter(|k| k.def.id != me.def.id && k.passed(seq, p.tail) && k.def.origin <= seq)
        .filter(|k| admits(&k.def.filters, subject));
    let sent = |k: &Position| k.line == me.line && k.def.joined.max(k.line_from) <= seq;
    seen.any(|k| anyone || (!missed && !me.is_alone() && sent(k)))
}

#[test]
fn asking_the_family_is_asking_each_of_them() {
    let mut state = 7u32;
    let mut below = |n: u32| {
        state = state.wrapping_mul(1_103_515_245).wrapping_add(12_345);
        (state >> 16) % n
    };
    let whose = [GROUP, ALONE, Addressee::Consumer(ConsumerId(2))];
    let filter = ["", ">", "a", "a.>", "a.*", "*.x", "a.x", "b"];
    let mut p = Positions::default();
    let (mut pass, mut yes, mut no) = (0, 0, 0);
    for birth in 1..100 {
        let (mut defs, mut readers) = (Vec::new(), Vec::new());
        // Few of an addressee are asked in another way than many.
        let places = if birth % 2 == 0 { 12 } else { 40 };
        for slot in 0..places {
            let who = below(3);
            let of = filter[below(8) as usize];
            let mut def = place(slot, whose[who as usize], of, 1 + u64::from(below(20)));
            // Some of the places are still the ones there were.
            def.id.birth = birth - below(2).min(birth - 1);
            (def.origin, def.joined) = (1 + u64::from(below(4)), u64::from(below(16)));
            def.acks = below(4) > 0;
            let line = (ConnectionId(u64::from(below(3))), ConsumerId(who));
            readers.extend((below(4) > 0).then_some((slot, line)));
            defs.push(def);
        }
        p.sync(&defs, &readers);
        plan(&mut p, &[below(12), below(12), below(12)]);
        for (seq, subject) in (1..20).flat_map(|seq| [&b"a"[..], b"a.x", b"b", b"c.x"].map(|s| (seq, s))) {
            pass += 1;
            for slot in (0..places).filter(|&slot| !p.at(slot).passed(seq, p.tail)).collect::<Vec<_>>() {
                let each = p.in_step < p.count && covered_by_any(&p, slot, seq, subject);
                assert_eq!(p.covered(slot, pass, seq, subject), each, "{slot} {seq} {subject:?}");
                (yes, no) = (yes + each as u32, no + !each as u32);
            }
        }
    }
    assert!(yes > 1000 && no > 1000, "{yes} {no}");
}

/// One turn of the drain asks all that wait. With as many questions as there
/// are places for each of them, a full window kept it busy for nothing.
#[test]
fn a_family_is_asked_once_for_each_line() {
    let mut p = Positions::default();
    let defs: Vec<_> = (0..100).map(|slot| place(slot, GROUP, &format!("s.{slot}"), 2)).collect();
    let readers: Vec<_> = (0..100).map(|slot| (slot, [A, B][slot as usize % 2])).collect();
    // Whatever reads when, each snapshot starts over.
    (0..3).for_each(|_| p.sync(&defs, &readers));
    defs.iter().for_each(|def| p.owe(def.id, 1));
    let asked = std::cell::Cell::new(0);
    let no_room = |_| {
        asked.set(asked.get() + 1);
        false
    };
    assert!(!p.can_move(no_room));
    assert_eq!((asked.replace(0), p.takers(7).len()), (2, 2));
    p.plan(100, no_room, &mut Vec::new(), &mut Vec::new());
    assert_eq!(asked.get(), 2 + 100, "the family, and each about its own way");
}

#[test]
fn what_is_owed_is_asked_about_until_nothing_changes() {
    let mut p = Positions::default();
    let defs = [place(0, GROUP, "", 5), place(1, GROUP, "a", 5)];
    p.sync(&defs, &[(0, A), (1, B)]);
    p.owe(defs[0].id, 2);
    assert_eq!(plan(&mut p, &[0]).0, vec![0], "another member has room");
    assert!(plan(&mut p, &[0, 1]).0.is_empty());
    assert!(!p.at_mut(0).owed.ask(9, |_| true, &mut Vec::new()));
    assert!(plan(&mut p, &[]).0.is_empty());
    p.ask_again();
    assert_eq!(plan(&mut p, &[]).0, vec![0]);
    p.at_mut(0).owed.settle(2);
    assert!(plan(&mut p, &[]).0.is_empty());
}

/// Said once: what was settled meanwhile is not owed again by a new snapshot.
#[test]
fn a_place_may_begin_with_something_owed() {
    let mut p = Positions::default();
    let defs = [PlaceDef { owed: [2, 3].into(), ..place(0, ALONE, "", 5) }];
    p.sync(&defs, &[(0, A)]);
    assert_eq!(plan(&mut p, &[]).0, vec![0]);
    p.at_mut(0).owed.settle(2);
    p.sync(&defs, &[(0, A)]);
    assert!(!p.at(0).owed.contains(2) && p.at(0).owed.contains(3));
}

#[test]
fn the_place_of_a_dead_reader_is_served_by_the_living() {
    let mut p = Positions::default();
    let defs = [place(0, ALONE, "", 5), place(1, ALONE, "", 5)];
    p.sync(&defs, &[(0, A), (1, B)]);
    p.owe(defs[0].id, 2);
    assert_eq!(p.shares_owed(0), None, "its own reader is there");
    p.sync(&defs, &[(1, B)]);
    assert_eq!(p.shares_owed(0), Some(ALONE));
    assert_eq!(plan(&mut p, &[]).0, vec![0]);
}

#[test]
fn it_can_move_only_if_somebody_there_has_a_window() {
    let mut p = Positions::default();
    assert!(!p.can_move(|_| true), "nobody reads");
    p.sync(&[place(0, ALONE, "", 5), place(1, GROUP, "", 5)], &[(0, A), (1, B)]);
    assert!(p.can_move(|b| b == 1));
    assert!(!p.can_move(|_| false));
    plan(&mut p, &[]);
    assert!(p.can_move(|_| false), "in step: it depends on the message");
}
