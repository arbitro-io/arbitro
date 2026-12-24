//! What a consumer acked never comes back to it: not after a restart, not
//! when the shard walks its store again for another consumer.

mod test_helper;
use std::time::Duration;

use arbitro_client_tokio::{
    AckPolicy, BatchEntry, Client, ClientError, ConsumerBuilder, DeliverMode, Message,
    StreamBuilder, SubscriptionHandle,
};
use bytes::Bytes;
use test_helper::{receive, TestServer, TestServerBuilder};

const QUIET: Duration = Duration::from_millis(400);

async fn stream(client: &Client, name: &[u8]) -> u32 {
    let filter = [name, b".>"].concat();
    StreamBuilder::new(name).filter(&filter).create(client).await.unwrap()
}

/// Consumer `name` on `stream`, taking what `filter` admits, from the oldest.
async fn consumer(client: &Client, stream: u32, name: &[u8], filter: &[u8], inflight: u16) -> u32 {
    ConsumerBuilder::new(name)
        .filter(filter)
        .ack_policy(AckPolicy::Explicit)
        .max_inflight(inflight)
        .deliver_mode(DeliverMode::Fanout)
        .ack_wait_ms(30_000)
        .create(client, stream)
        .await
        .unwrap()
}

/// One message to every subject, `rounds` times over.
async fn publish(client: &Client, rounds: u32, to: &[(u32, &[u8])]) {
    for n in 0..rounds {
        for &(stream, subject) in to {
            loop {
                match client.publish(stream, subject, Bytes::from(n.to_string())) {
                    Ok(()) => break,
                    Err(ClientError::QueueFull) => tokio::task::yield_now().await,
                    Err(e) => panic!("publish: {e}"),
                }
            }
        }
    }
    let &(stream, subject) = to.last().unwrap();
    client.publish_wait(stream, subject, Bytes::from_static(b"end")).await.unwrap();
}

/// Take and ack everything there is. Returns how many.
async fn work(sub: &mut SubscriptionHandle, due: usize) -> usize {
    receive(sub, due).await.len()
}

/// One shard, on the files in `dir`.
async fn start(dir: &tempfile::TempDir) -> TestServer {
    TestServerBuilder::new()
        .data_dir(dir.path().to_str().unwrap())
        .shard_count(1)
        .spawn()
        .await
}

/// Run `consumer` to the end of its stream, restart the broker, and count what
/// it is given again.
async fn given_again_after_a_restart(
    subjects: &[(&[u8], &[u8])],
    reads: &[u8],
    filter: &[u8],
) -> usize {
    let dir = tempfile::tempdir().unwrap();
    let mut server = start(&dir).await;
    let client = server.connect().await;
    let mut to = Vec::new();
    for &(name, subject) in subjects {
        to.push((stream(&client, name).await, subject));
    }
    let at = stream(&client, reads).await;
    publish(&client, 50, &to).await;
    let id = consumer(&client, at, b"worker", filter, 1000).await;
    let mut sub = client.subscribe(at, id, b"").await.unwrap();
    assert_eq!(work(&mut sub, 50).await, 50);
    drop((sub, client));
    server.shutdown().await;

    let mut server = start(&dir).await;
    let client = server.connect().await;
    let id = consumer(&client, at, b"worker", filter, 1000).await;
    let mut sub = client.subscribe(at, id, b"").await.unwrap();
    let again = work(&mut sub, 0).await;
    server.shutdown().await;
    again
}

#[tokio::test(flavor = "multi_thread")]
async fn a_restart_beside_another_stream() {
    let subjects: &[(&[u8], &[u8])] = &[(b"mine", b"mine.a"), (b"other", b"other.a")];
    assert_eq!(given_again_after_a_restart(subjects, b"mine", b"").await, 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_restart_of_a_consumer_with_a_filter() {
    let subjects: &[(&[u8], &[u8])] = &[(b"mine", b"mine.a"), (b"mine", b"mine.b")];
    assert_eq!(given_again_after_a_restart(subjects, b"mine", b"mine.a").await, 0);
}

/// How far the shard got is not how far each consumer got.
#[tokio::test(flavor = "multi_thread")]
async fn a_restart_beside_a_consumer_that_never_started() {
    let dir = tempfile::tempdir().unwrap();
    let mut server = start(&dir).await;
    let client = server.connect().await;
    let mine = stream(&client, b"mine").await;
    let done = consumer(&client, mine, b"done", b"", 1000).await;
    consumer(&client, mine, b"idle", b"", 1000).await;
    let mut sub = client.subscribe(mine, done, b"").await.unwrap();
    publish(&client, 50, &[(mine, b"mine.a")]).await;
    assert_eq!(work(&mut sub, 51).await, 51);
    drop((sub, client));
    server.shutdown().await;

    let mut server = start(&dir).await;
    let client = server.connect().await;
    let done = consumer(&client, mine, b"done", b"", 1000).await;
    let idle = consumer(&client, mine, b"idle", b"", 1000).await;
    let mut done = client.subscribe(mine, done, b"").await.unwrap();
    let mut idle = client.subscribe(mine, idle, b"").await.unwrap();
    assert_eq!(work(&mut idle, 51).await, 51);
    assert_eq!(work(&mut done, 0).await, 0);
    server.shutdown().await;
}

/// One job that takes long keeps nothing back of what was done after it, also
/// when that was more than the consumer may have in flight.
#[tokio::test(flavor = "multi_thread")]
async fn a_restart_during_a_long_job() {
    let dir = tempfile::tempdir().unwrap();
    let mut server = start(&dir).await;
    let client = server.connect().await;
    let mine = stream(&client, b"mine").await;
    let id = consumer(&client, mine, b"worker", b"", 100).await;
    let mut sub = client.subscribe(mine, id, b"").await.unwrap();
    publish(&client, 1_000, &[(mine, b"mine.a")]).await;
    let long = sub.recv().await.unwrap();
    assert_eq!(work(&mut sub, 1_000).await, 1_000);
    drop((sub, client));
    server.shutdown().await;

    let mut server = start(&dir).await;
    let client = server.connect().await;
    let mut sub = client.subscribe(mine, id, b"").await.unwrap();
    let again: Vec<u64> = receive(&mut sub, 1).await.iter().map(|m| m.seq).collect();
    assert_eq!(again, [long.seq]);
    server.shutdown().await;
}

/// Two members of a group, each with its own filter. What one had in flight
/// goes to the other, if that is the only one to come back.
#[tokio::test(flavor = "multi_thread")]
async fn a_restart_after_which_one_member_stays_away() {
    let dir = tempfile::tempdir().unwrap();
    let mut server = start(&dir).await;
    let client = server.connect().await;
    let mine = stream(&client, b"mine").await;
    let team = ConsumerBuilder::new(b"team")
        .ack_policy(AckPolicy::Explicit)
        .max_inflight(100)
        .ack_wait_ms(30_000)
        .create(&client, mine)
        .await
        .unwrap();
    let mut leaves = client.subscribe(mine, team, b"mine.a").await.unwrap();
    client.publish_wait(mine, b"mine.a", Bytes::new()).await.unwrap();
    let held = leaves.recv().await.unwrap();
    let mut stays = client.subscribe(mine, team, b"").await.unwrap();
    publish(&client, 10, &[(mine, b"mine.b")]).await;
    assert_eq!(work(&mut stays, 11).await, 11);
    drop((leaves, stays, client));
    server.shutdown().await;

    let mut server = start(&dir).await;
    let client = server.connect().await;
    let mut stays = client.subscribe(mine, team, b"").await.unwrap();
    let again: Vec<u64> = receive(&mut stays, 1).await.iter().map(|m| m.seq).collect();
    assert_eq!(again, [held.seq]);
    server.shutdown().await;
}

/// The first subscription a consumer ever has to a subject reads its history,
/// however far another one got before the restart.
#[tokio::test(flavor = "multi_thread")]
async fn a_restart_and_then_a_subscription_to_something_else() {
    let dir = tempfile::tempdir().unwrap();
    let mut server = start(&dir).await;
    let client = server.connect().await;
    let mine = stream(&client, b"mine").await;
    let id = consumer(&client, mine, b"worker", b"", 1000).await;
    let mut sub = client.subscribe(mine, id, b"mine.a").await.unwrap();
    publish(&client, 50, &[(mine, b"mine.b"), (mine, b"mine.a")]).await;
    assert_eq!(work(&mut sub, 51).await, 51);
    drop((sub, client));
    server.shutdown().await;

    let mut server = start(&dir).await;
    let client = server.connect().await;
    let id = consumer(&client, mine, b"worker", b"", 1000).await;
    let mut other = client.subscribe(mine, id, b"mine.b").await.unwrap();
    assert_eq!(work(&mut other, 50).await, 50);
    let mut same = client.subscribe(mine, id, b"mine.a").await.unwrap();
    assert_eq!(work(&mut same, 0).await, 0);
    server.shutdown().await;
}

/// Ids are recycled. What the old owner of one had acked is nothing the new
/// one did.
#[tokio::test(flavor = "multi_thread")]
async fn a_restart_with_the_id_of_a_deleted_consumer() {
    let dir = tempfile::tempdir().unwrap();
    let mut server = start(&dir).await;
    let client = server.connect().await;
    let mine = stream(&client, b"mine").await;
    let old = consumer(&client, mine, b"old", b"", 1000).await;
    let mut sub = client.subscribe(mine, old, b"").await.unwrap();
    publish(&client, 50, &[(mine, b"mine.a")]).await;
    assert_eq!(work(&mut sub, 51).await, 51);
    // Its progress is written down twice a second.
    tokio::time::sleep(Duration::from_secs(1)).await;
    drop(sub);
    client.delete_consumer(old).await.unwrap();
    let new = consumer(&client, mine, b"new", b"", 1000).await;
    assert_eq!(new, old, "the id was not recycled: this test proves nothing");
    drop(client);
    server.shutdown().await;

    let mut server = start(&dir).await;
    let client = server.connect().await;
    let new = consumer(&client, mine, b"new", b"", 1000).await;
    let mut sub = client.subscribe(mine, new, b"").await.unwrap();
    assert_eq!(work(&mut sub, 51).await, 51);
    server.shutdown().await;
}

/// A late consumer reads from the beginning: everything is walked again.
#[tokio::test(flavor = "multi_thread")]
async fn a_late_consumer_beside_a_finished_one() {
    let mut server = TestServerBuilder::new().shard_count(1).spawn().await;
    let client = server.connect().await;
    let mine = stream(&client, b"mine").await;
    let other = stream(&client, b"other").await;
    publish(&client, 6_000, &[(mine, b"mine.a"), (other, b"other.a")]).await;

    let first = consumer(&client, mine, b"first", b"", 10_000).await;
    let mut first = client.subscribe(mine, first, b"").await.unwrap();
    assert_eq!(work(&mut first, 6_000).await, 6_000);

    let late = consumer(&client, mine, b"late", b"", 10_000).await;
    let mut late = client.subscribe(mine, late, b"").await.unwrap();
    assert_eq!(work(&mut late, 6_000).await, 6_000);
    assert_eq!(work(&mut first, 0).await, 0, "acked messages came back");
    server.shutdown().await;
}

/// Two subscriptions share a consumer, each with its own filter. What arrives
/// for one while it is away is still owed to it.
#[tokio::test(flavor = "multi_thread")]
async fn a_subscription_that_was_away_gets_what_it_missed() {
    let mut server = TestServerBuilder::new().shard_count(1).spawn().await;
    let client = server.connect().await;
    let mine = stream(&client, b"mine").await;
    let id = consumer(&client, mine, b"worker", b"", 1000).await;
    let mut stays = client.subscribe(mine, id, b"mine.a").await.unwrap();
    let leaves = client.subscribe(mine, id, b"mine.b").await.unwrap();
    drop(leaves);

    publish(&client, 50, &[(mine, b"mine.b"), (mine, b"mine.a")]).await;
    assert_eq!(work(&mut stays, 51).await, 51);
    let mut back = client.subscribe(mine, id, b"mine.b").await.unwrap();
    assert_eq!(work(&mut back, 50).await, 50, "messages lost while it was away");
    server.shutdown().await;
}

/// The last thing many programs do: take a message, ack it and leave.
#[tokio::test(flavor = "multi_thread")]
async fn an_ack_right_before_leaving_counts() {
    let mut server = TestServerBuilder::new().shard_count(1).spawn().await;
    let client = server.connect().await;
    let mine = stream(&client, b"mine").await;
    let id = consumer(&client, mine, b"worker", b"", 1000).await;
    let mut again = 0;
    for round in 0..200u32 {
        let mut sub = client.subscribe(mine, id, b"").await.unwrap();
        let payload = Bytes::from(round.to_string());
        client.publish_wait(mine, b"mine.a", payload.clone()).await.unwrap();
        loop {
            let m = sub.recv().await.unwrap();
            m.ack();
            if m.data() == payload {
                break;
            }
            again += 1;
        }
    }
    server.shutdown().await;
    assert_eq!(again, 0, "acked messages came back");
}

/// Thousands are acked at once while the first one is still at work.
#[tokio::test(flavor = "multi_thread")]
async fn every_ack_arrives_however_many_there_are() {
    const MESSAGES: u32 = 20_000;
    let mut server = TestServerBuilder::new().shard_count(1).spawn().await;
    let client = server.connect().await;
    let mine = stream(&client, b"mine").await;
    let id = consumer(&client, mine, b"worker", b"", 30_000).await;
    let mut sub = client.subscribe(mine, id, b"").await.unwrap();
    let payload = Bytes::from_static(b"x");
    let all: Vec<_> = (0..MESSAGES).map(|_| BatchEntry::new(b"mine.a", payload.clone())).collect();
    client.publish_batch_wait(mine, &all).await.unwrap();
    let mut got = Vec::new();
    while got.len() < MESSAGES as usize {
        assert!(sub.recv_batch(&mut got, MESSAGES as usize).await > 0);
    }
    got[1..].iter().for_each(Message::ack);

    let mut waiting = 0;
    for _ in 0..200 {
        waiting = client.get_pending(id).await.unwrap();
        if waiting == 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    server.shutdown().await;
    assert_eq!(waiting, 1, "acks that never arrived");
}

/// Members of a queue group with a consumer each: a message goes to one of
/// them, also when another had no room for it.
#[tokio::test(flavor = "multi_thread")]
async fn a_queue_member_without_room_does_not_get_a_second_copy() {
    let mut server = TestServerBuilder::new().shard_count(1).spawn().await;
    let client = server.connect().await;
    let mine = stream(&client, b"mine").await;
    let mut members = Vec::new();
    for (name, inflight) in [(b"slow", 1), (b"fast", 1000)] {
        let member = ConsumerBuilder::new(name)
            .group(b"team")
            .ack_policy(AckPolicy::Explicit)
            .max_inflight(inflight)
            .ack_wait_ms(30_000)
            .create(&client, mine)
            .await
            .unwrap();
        members.push(member);
    }
    let mut slow = client.subscribe(mine, members[0], b"").await.unwrap();
    let mut fast = client.subscribe(mine, members[1], b"").await.unwrap();
    publish(&client, 200, &[(mine, b"mine.a")]).await;

    let slow = tokio::spawn(async move {
        let mut seqs = Vec::new();
        while let Ok(Some(m)) = tokio::time::timeout(QUIET * 2, slow.recv()).await {
            tokio::time::sleep(Duration::from_millis(5)).await;
            seqs.push(m.seq);
            m.ack();
        }
        seqs
    });
    let (mut seqs, mut in_flight) = (Vec::new(), Vec::new());
    while let Ok(Some(m)) = tokio::time::timeout(QUIET, fast.recv()).await {
        seqs.push(m.seq);
        in_flight.push(m);
    }
    seqs.extend(slow.await.unwrap());
    let given = seqs.len();
    seqs.sort_unstable();
    seqs.dedup();
    assert_eq!((given, seqs.len()), (201, 201), "(deliveries, messages)");
    server.shutdown().await;
}
