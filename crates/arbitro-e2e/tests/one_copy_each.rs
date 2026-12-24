//! Who gets a message, and how many times: a group gets it once, independent
//! subscribers once each, and what one of them refuses comes back to that one.

mod test_helper;
use std::time::Duration;

use arbitro_client_tokio::{
    AckPolicy, Client, ConsumerBuilder, DeliverMode, Message, StreamBuilder, SubscriptionHandle,
};
use bytes::Bytes;
use test_helper::{TestServer, TestServerBuilder};

const QUIET: Duration = Duration::from_millis(400);
const EXPLICIT: AckPolicy = AckPolicy::Explicit;
const NO_ACK: AckPolicy = AckPolicy::None;
const FANOUT: DeliverMode = DeliverMode::Fanout;
const QUEUE: DeliverMode = DeliverMode::Queue;

struct Asked<'a> {
    name: &'a [u8],
    group: &'a [u8],
    inflight: u16,
    acks: AckPolicy,
    mode: DeliverMode,
}

async fn one_shard() -> (TestServer, Client, u32) {
    let server = TestServerBuilder::new().shard_count(1).spawn().await;
    let client = server.connect().await;
    let stream = StreamBuilder::new(b"mine").filter(b"mine.>").create(&client).await.unwrap();
    (server, client, stream)
}

async fn consumer(client: &Client, stream: u32, asked: Asked<'_>) -> u32 {
    let Asked { name, group, inflight, acks, mode } = asked;
    let ack_wait_ms = if acks == NO_ACK { 0 } else { 30_000 };
    ConsumerBuilder::new(name)
        .group(group)
        .ack_policy(acks)
        .max_inflight(inflight)
        .deliver_mode(mode)
        .ack_wait_ms(ack_wait_ms)
        .create(client, stream)
        .await
        .unwrap()
}

async fn publish(client: &Client, stream: u32, subject: &[u8], count: u32) {
    for n in 1..count {
        client.publish(stream, subject, Bytes::from(n.to_string())).unwrap();
    }
    client.publish_wait(stream, subject, Bytes::from_static(b"end")).await.unwrap();
}

/// What arrives until nothing does for a while.
async fn take_all(sub: &mut SubscriptionHandle) -> Vec<Message> {
    let mut got = Vec::new();
    while let Ok(Some(m)) = tokio::time::timeout(QUIET, sub.recv()).await {
        got.push(m);
    }
    got
}

fn sorted_seqs<'a>(messages: impl IntoIterator<Item = &'a Message>) -> Vec<u64> {
    let mut seqs: Vec<u64> = messages.into_iter().map(|m| m.seq).collect();
    seqs.sort_unstable();
    seqs
}

/// Nobody acks here: what was given is the only sign that it was given.
#[tokio::test(flavor = "multi_thread")]
async fn a_group_that_does_not_ack_gets_each_message_once() {
    let (mut server, client, mine) = one_shard().await;
    let mut members = Vec::new();
    for name in [b"one", b"two"] {
        let asked = Asked { name, group: b"team", inflight: 0, acks: NO_ACK, mode: QUEUE };
        let id = consumer(&client, mine, asked).await;
        members.push(client.subscribe(mine, id, b"").await.unwrap());
    }
    publish(&client, mine, b"mine.a", 500).await;
    let mut got = Vec::new();
    for member in &mut members {
        got.push(take_all(member).await);
    }
    assert!(got.iter().all(|g| !g.is_empty()), "one of them got nothing");
    let seqs = sorted_seqs(got.iter().flatten());
    let mut once = seqs.clone();
    once.dedup();
    assert_eq!((seqs.len(), once.len()), (500, 500), "(deliveries, messages)");
    server.shutdown().await;
}

/// A member with a filter of its own takes over what fits it, once.
#[tokio::test(flavor = "multi_thread")]
async fn what_a_dead_member_had_goes_to_one_that_reads_it() {
    let (mut server, client, mine) = one_shard().await;
    let asked = Asked { name: b"team", group: b"team", inflight: 1000, acks: EXPLICIT, mode: QUEUE };
    let team = consumer(&client, mine, asked).await;
    let dies = server.connect().await;
    let mut wide = dies.subscribe(mine, team, b"mine.>").await.unwrap();
    publish(&client, mine, b"mine.a", 20).await;
    publish(&client, mine, b"mine.b", 20).await;
    assert_eq!(take_all(&mut wide).await.len(), 40);

    let mut narrow = client.subscribe(mine, team, b"mine.a").await.unwrap();
    assert_eq!(take_all(&mut narrow).await.len(), 0, "they are in flight");
    drop((wide, dies));
    let taken_over = take_all(&mut narrow).await;
    assert!(taken_over.iter().all(|m| m.subject() == b"mine.a"));
    assert_eq!(taken_over.len(), 20);
    server.shutdown().await;
}

/// Two instances of one consumer have a copy each. A nack is of the copy of
/// whoever sends it.
#[tokio::test(flavor = "multi_thread")]
async fn a_nack_gives_it_again_to_who_sent_it() {
    let (mut server, client, mine) = one_shard().await;
    let other = server.connect().await;
    let asked = Asked { name: b"twin", group: b"twin", inflight: 100, acks: EXPLICIT, mode: FANOUT };
    let twin = consumer(&client, mine, asked).await;
    let mut first = client.subscribe(mine, twin, b"").await.unwrap();
    let mut second = other.subscribe(mine, twin, b"").await.unwrap();
    publish(&client, mine, b"mine.a", 1).await;
    let kept = take_all(&mut first).await;
    let refused = take_all(&mut second).await;
    assert_eq!((kept.len(), refused.len()), (1, 1));

    refused[0].nack();
    let again = take_all(&mut second).await;
    assert_eq!(sorted_seqs(&again), sorted_seqs(&refused));
    assert_eq!(take_all(&mut first).await.len(), 0, "it did not refuse anything");
    server.shutdown().await;
}

/// The message is gone, the room it took in the window is not until its ack.
#[tokio::test(flavor = "multi_thread")]
async fn the_ack_of_a_purged_message_makes_room() {
    let (mut server, client, mine) = one_shard().await;
    let asked = Asked { name: b"one", group: b"one", inflight: 1, acks: EXPLICIT, mode: FANOUT };
    let id = consumer(&client, mine, asked).await;
    let mut sub = client.subscribe(mine, id, b"").await.unwrap();
    publish(&client, mine, b"mine.a", 1).await;
    let held = take_all(&mut sub).await;
    assert_eq!(held.len(), 1);
    client.purge_stream(b"mine").await.unwrap();
    publish(&client, mine, b"mine.b", 1).await;
    held[0].ack();
    let next = take_all(&mut sub).await;
    assert_eq!(next.len(), 1);
    assert_eq!(next[0].subject(), b"mine.b");
    server.shutdown().await;
}
