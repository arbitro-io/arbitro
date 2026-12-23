use super::*;
use crate::shard::place::filters;
use arbitro_engine_v2::types::{ConsumerId, QueueId};

const A: ConnectionId = ConnectionId(1);
const B: ConnectionId = ConnectionId(2);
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
    assert!(!p.passed(0, 5) && p.passed(0, 4));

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
    assert!(p.passed(0, 6) && !p.passed(0, 7));
}

#[test]
fn a_member_steps_over_what_another_was_given() {
    let mut p = Positions::default();
    p.sync(&[place(0, GROUP, "a.>", 1), place(1, GROUP, "a.x", 1)], &[(0, A), (1, B)]);
    plan(&mut p, &[]);
    p.stop(1, 4);
    p.advance(Walk::Tail, 6, &[]);
    assert!(p.covered(1, 4, b"a.x"));
    assert!(!p.covered(1, 4, b"b"), "the other one does not take those");
    assert!(!p.covered(1, 6, b"a.x"), "nobody got there yet");
}

#[test]
fn a_late_subscription_gets_only_what_no_other_was_given() {
    let mut p = Positions::default();
    let mut late = place(1, ALONE, "", 1);
    late.joined = 10;
    p.sync(&[place(0, ALONE, "a", 20), late], &[(0, A), (1, B)]);
    assert!(p.covered(1, 9, b"a"));
    assert!(!p.covered(1, 9, b"b"), "nobody asked for it before");
    assert!(!p.covered(1, 10, b"a"), "published after it joined: its own copy");
}

#[test]
fn one_socket_is_sent_one_copy() {
    let mut p = Positions::default();
    let defs = [place(0, ALONE, "", 20), place(1, ALONE, "a", 1)];
    p.sync(&defs, &[(0, A), (1, A)]);
    assert!(p.covered(1, 5, b"a"));
    p.sync(&defs, &[(0, B), (1, A)]);
    assert!(!p.covered(1, 5, b"a"));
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
    assert!(!p.shares_owed(0), "its own reader is there");
    p.sync(&defs, &[(1, B)]);
    assert!(p.shares_owed(0));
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
