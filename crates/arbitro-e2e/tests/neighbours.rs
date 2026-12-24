//! Consumers that share a shard do not wait for each other: one that has no
//! room, or is paused, holds up its own messages only.

mod test_helper;
use std::time::Duration;

use arbitro_client_tokio::{
    AckPolicy, Client, ConsumerBuilder, DeliverMode, StreamBuilder, SubscriptionHandle,
};
use bytes::Bytes;
use test_helper::TestServerBuilder;

/// Far more than the drain reads in one go.
const MESSAGES: u32 = 3_000;

async fn stream(client: &Client, name: &[u8]) -> u32 {
    let filter = [name, b".>"].concat();
    StreamBuilder::new(name).filter(&filter).create(client).await.unwrap()
}

async fn consumer(client: &Client, stream: u32, name: &[u8], inflight: u16) -> u32 {
    ConsumerBuilder::new(name)
        .ack_policy(AckPolicy::Explicit)
        .max_inflight(inflight)
        .deliver_mode(DeliverMode::Fanout)
        .ack_wait_ms(30_000)
        .create(client, stream)
        .await
        .unwrap()
}

async fn publish(client: &Client, stream: u32, subject: &[u8]) {
    for n in 1..MESSAGES {
        client.publish(stream, subject, Bytes::from(n.to_string())).unwrap();
    }
    client.publish_wait(stream, subject, Bytes::from_static(b"end")).await.unwrap();
}

/// Take and ack until `want` arrived or nothing did for two seconds.
async fn work(sub: &mut SubscriptionHandle, want: u32) -> u32 {
    let mut done = 0;
    while done < want {
        let Ok(Some(m)) = tokio::time::timeout(Duration::from_secs(2), sub.recv()).await else {
            break;
        };
        m.ack();
        done += 1;
    }
    done
}

#[tokio::test(flavor = "multi_thread")]
async fn a_consumer_with_a_full_window_holds_up_nobody() {
    let mut server = TestServerBuilder::new().shard_count(1).spawn().await;
    let client = server.connect().await;
    let mine = stream(&client, b"mine").await;
    let slow = consumer(&client, mine, b"slow", 1).await;
    let fast = consumer(&client, mine, b"fast", 1000).await;
    let mut slow = client.subscribe(mine, slow, b"").await.unwrap();
    let mut fast = client.subscribe(mine, fast, b"").await.unwrap();

    publish(&client, mine, b"mine.a").await;
    assert_eq!(work(&mut fast, MESSAGES).await, MESSAGES);
    assert_eq!(work(&mut slow, MESSAGES).await, MESSAGES, "and the slow one gets all of its own");
    server.shutdown().await;
}

/// Whoever starts from the beginning makes the shard read it all again.
#[tokio::test(flavor = "multi_thread")]
async fn a_late_consumer_does_not_hurry_a_delayed_nack() {
    const DELAY: Duration = Duration::from_millis(1500);
    let mut server = TestServerBuilder::new().shard_count(1).spawn().await;
    let client = server.connect().await;
    let mine = stream(&client, b"mine").await;
    let refuses = consumer(&client, mine, b"refuses", 1000).await;
    let mut refuses = client.subscribe(mine, refuses, b"").await.unwrap();
    client.publish_wait(mine, b"mine.a", Bytes::from_static(b"once")).await.unwrap();
    let first = refuses.recv().await.unwrap();
    let refused = std::time::Instant::now();
    first.nack_delay(DELAY.as_millis() as u32);

    let late = consumer(&client, mine, b"late", 1000).await;
    let mut late = client.subscribe(mine, late, b"").await.unwrap();
    assert_eq!(work(&mut late, 1).await, 1);
    let again = tokio::time::timeout(DELAY * 3, refuses.recv()).await.expect("never came back");
    assert_eq!(again.unwrap().seq, first.seq);
    assert!(refused.elapsed() >= DELAY, "after {:?}", refused.elapsed());
    server.shutdown().await;
}

/// The client sends both nacks in one frame.
#[tokio::test(flavor = "multi_thread")]
async fn a_long_delay_is_not_that_of_the_next_nack() {
    let mut server = TestServerBuilder::new().spawn().await;
    let client = server.connect().await;
    let mine = stream(&client, b"mine").await;
    let refuses = consumer(&client, mine, b"refuses", 1000).await;
    let mut refuses = client.subscribe(mine, refuses, b"").await.unwrap();
    for _ in 0..2 {
        client.publish_wait(mine, b"mine.a", Bytes::from_static(b"twice")).await.unwrap();
    }
    let (late, soon) = (refuses.recv().await.unwrap(), refuses.recv().await.unwrap());
    late.nack_delay(60_000);
    soon.nack_delay(50);
    let again = tokio::time::timeout(Duration::from_secs(3), refuses.recv()).await;
    assert_eq!(again.expect("it waits for the other one").unwrap().seq, soon.seq);
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_paused_consumer_holds_up_nobody() {
    let mut server = TestServerBuilder::new().shard_count(1).spawn().await;
    let client = server.connect().await;
    let mine = stream(&client, b"mine").await;
    let other = stream(&client, b"other").await;
    let paused = consumer(&client, other, b"paused", 1000).await;
    let runs = consumer(&client, mine, b"runs", 1000).await;
    let mut paused_sub = client.subscribe(other, paused, b"").await.unwrap();
    let mut runs = client.subscribe(mine, runs, b"").await.unwrap();
    client.pause_consumer(paused).await.unwrap();

    publish(&client, other, b"other.a").await;
    publish(&client, mine, b"mine.a").await;
    assert_eq!(work(&mut runs, MESSAGES).await, MESSAGES);

    client.resume_consumer(paused).await.unwrap();
    assert_eq!(work(&mut paused_sub, MESSAGES).await, MESSAGES);
    server.shutdown().await;
}
