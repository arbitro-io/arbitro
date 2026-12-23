//! One consumer, several filtered subscriptions — same connection and across
//! connections. Plus: may two consumers share a filter?
//!
//! Every subscription has a filter of its own here. With the same one, "only the
//! last one receives" and "they share the load" look alike.

mod test_helper;
use test_helper::{receive_each, TestServerBuilder};

use arbitro_client_tokio::{
    AckPolicy, Client, ClientError, ConsumerBuilder, DeliverMode, Message, StreamBuilder,
};
use arbitro_proto::error::ErrorCode;
use bytes::Bytes;

const ORDERS: usize = 3;
const PAYMENTS: usize = 2;
const AUDIT: usize = 1;
const TOTAL: usize = ORDERS + PAYMENTS + AUDIT;
/// What three subscriptions get: orders, payments and the catch-all.
const PER_CONSUMER: usize = ORDERS + PAYMENTS + TOTAL;

#[tokio::test]
async fn filtered_subs_on_one_consumer_across_connections() {
    let mut server = TestServerBuilder::new().spawn().await;
    let admin = server.connect().await;

    let (stream_id, consumer_id) = setup(&admin, b"triage_a", b"worker_a").await;

    // Three CONNECTIONS, one consumer, three filters.
    let c1 = server.connect().await;
    let mut orders = c1
        .subscribe(stream_id, consumer_id, b"orders.*")
        .await
        .expect("subscribe orders");
    let c2 = server.connect().await;
    let mut pay = c2
        .subscribe(stream_id, consumer_id, b"payments.*")
        .await
        .expect("subscribe payments");
    let c3 = server.connect().await;
    let mut all = c3
        .subscribe(stream_id, consumer_id, b"*.>")
        .await
        .expect("subscribe all");

    publish_fixture(&admin, stream_id).await;

    let got = receive_each([&mut orders, &mut pay, &mut all], PER_CONSUMER).await;
    server.shutdown().await;
    assert_outcome("across connections", &got);
}

#[tokio::test]
async fn filtered_subs_on_one_consumer_same_connection() {
    let mut server = TestServerBuilder::new().spawn().await;
    let admin = server.connect().await;

    let (stream_id, consumer_id) = setup(&admin, b"triage_b", b"worker_b").await;

    // ONE connection, one consumer, three filters.
    let c = server.connect().await;
    let mut orders = c
        .subscribe(stream_id, consumer_id, b"orders.*")
        .await
        .expect("subscribe orders");
    let mut pay = c
        .subscribe(stream_id, consumer_id, b"payments.*")
        .await
        .expect("subscribe payments");
    let mut all = c
        .subscribe(stream_id, consumer_id, b"*.>")
        .await
        .expect("subscribe all");

    publish_fixture(&admin, stream_id).await;

    let got = receive_each([&mut orders, &mut pay, &mut all], PER_CONSUMER).await;
    server.shutdown().await;
    assert_outcome("same connection", &got);
}

/// Four connections, each with the same three filtered subscriptions on the SAME
/// consumer. Under fanout every connection gets it all, split between its own
/// three.
///
/// A connection with `[0, 0, 6]` is a client that merged its three handles.
/// Connections that disagree are the broker's fault.
#[tokio::test]
async fn filtered_subs_on_four_connections() {
    let mut server = TestServerBuilder::new().spawn().await;
    let admin = server.connect().await;

    let (stream_id, consumer_id) = setup(&admin, b"triage_quad", b"worker_quad").await;

    const CONNS: usize = 4;
    let mut conns = Vec::with_capacity(CONNS);
    let mut subs = Vec::with_capacity(3 * CONNS);
    for _ in 0..CONNS {
        let c = server.connect().await;
        let orders = c
            .subscribe(stream_id, consumer_id, b"orders.*")
            .await
            .expect("subscribe orders");
        let pay = c
            .subscribe(stream_id, consumer_id, b"payments.*")
            .await
            .expect("subscribe payments");
        let all = c
            .subscribe(stream_id, consumer_id, b"*.>")
            .await
            .expect("subscribe all");
        conns.push(c);
        subs.extend([orders, pay, all]);
    }

    publish_fixture(&admin, stream_id).await;

    let got = receive_each(&mut subs, CONNS * PER_CONSUMER).await;
    server.shutdown().await;
    for (i, got) in got.chunks(3).enumerate() {
        assert_outcome(&format!("connection {i}"), got);
    }
}

/// Two consumers, same stream, SAME filter, different names: two readers that
/// know nothing of each other. Only the filters of streams may not overlap.
#[tokio::test]
async fn two_consumers_may_share_one_filter() {
    let mut server = TestServerBuilder::new().spawn().await;
    let admin = server.connect().await;

    let stream_id = StreamBuilder::new(b"shared_filter")
        .filter(b"*.>")
        .create(&admin)
        .await
        .expect("stream");

    let first = ConsumerBuilder::new(b"reader_one")
        .filter(b"orders.>")
        .ack_policy(AckPolicy::Explicit)
        .max_inflight(100)
        .ack_wait_ms(30_000)
        .create(&admin, stream_id)
        .await
        .expect("first consumer with orders.> filter");

    let second = ConsumerBuilder::new(b"reader_two")
        .filter(b"orders.>")
        .ack_policy(AckPolicy::Explicit)
        .max_inflight(100)
        .ack_wait_ms(30_000)
        .create(&admin, stream_id)
        .await
        .expect("second consumer with the same filter");
    assert_ne!(first, second, "two consumers sharing a filter collapsed onto one id");

    let c1 = server.connect().await;
    let mut s1 = c1.subscribe(stream_id, first, b"").await.expect("sub 1");
    let c2 = server.connect().await;
    let mut s2 = c2.subscribe(stream_id, second, b"").await.expect("sub 2");
    for i in 0..3 {
        let subject = format!("orders.{i}");
        admin.publish_wait(stream_id, subject.as_bytes(), Bytes::from("o")).await.expect("publish");
    }

    let got = receive_each([&mut s1, &mut s2], 6).await;
    server.shutdown().await;
    assert_eq!((got[0].len(), got[1].len()), (3, 3), "each reads it all");
}

/// The same name twice on one stream is the same consumer. With another
/// configuration it is refused: a silent no-op would leave the caller with a
/// filter it never got.
#[tokio::test]
async fn two_consumers_with_the_same_name() {
    let mut server = TestServerBuilder::new().spawn().await;
    let admin = server.connect().await;

    let stream_id = StreamBuilder::new(b"same_name")
        .filter(b"*.>")
        .create(&admin)
        .await
        .expect("stream");

    let first = ConsumerBuilder::new(b"duplicate")
        .filter(b"orders.>")
        .ack_policy(AckPolicy::Explicit)
        .max_inflight(100)
        .ack_wait_ms(30_000)
        .create(&admin, stream_id)
        .await
        .expect("first consumer");

    let same_config = ConsumerBuilder::new(b"duplicate")
        .filter(b"orders.>")
        .ack_policy(AckPolicy::Explicit)
        .max_inflight(100)
        .ack_wait_ms(30_000)
        .create(&admin, stream_id)
        .await
        .expect("the same configuration again");

    let other_config = ConsumerBuilder::new(b"duplicate")
        .filter(b"telemetry.>")
        .ack_policy(AckPolicy::Explicit)
        .max_inflight(999)
        .ack_wait_ms(30_000)
        .create(&admin, stream_id)
        .await;
    server.shutdown().await;

    assert_eq!(same_config, first, "a second consumer with the same name");
    assert!(
        matches!(other_config, Err(ClientError::Broker { code: ErrorCode::InvalidConsumerConfig })),
        "{other_config:?}"
    );
}

/// Both at once: three connections, each with three CONSUMERS of three filtered
/// SUBSCRIPTIONS. Consumers know nothing of each other. The subscriptions of one
/// consumer share the copy its connection gets.
#[tokio::test]
async fn nine_consumers_each_with_three_filtered_subscriptions() {
    let mut server = TestServerBuilder::new().spawn().await;
    let admin = server.connect().await;

    let stream_id = StreamBuilder::new(b"triage_nine")
        .filter(b"*.>")
        .create(&admin)
        .await
        .expect("stream");

    const CONNS: usize = 3;
    const CONSUMERS_PER_CONN: usize = 3;

    let mut conns = Vec::with_capacity(CONNS);
    let mut subs = Vec::with_capacity(3 * CONNS * CONSUMERS_PER_CONN);
    for ci in 0..CONNS {
        let c = server.connect().await;
        for si in 0..CONSUMERS_PER_CONN {
            // Its own consumer, wide open. Every narrowing is subscription-side.
            let consumer_id = ConsumerBuilder::new(format!("w_{ci}_{si}").as_bytes())
                .ack_policy(AckPolicy::Explicit)
                .deliver_mode(DeliverMode::Fanout)
                .max_inflight(1_000)
                .ack_wait_ms(30_000)
                .create(&admin, stream_id)
                .await
                .expect("consumer");

            let orders = c
                .subscribe(stream_id, consumer_id, b"orders.*")
                .await
                .expect("subscribe orders");
            let pay = c
                .subscribe(stream_id, consumer_id, b"payments.*")
                .await
                .expect("subscribe payments");
            let all = c
                .subscribe(stream_id, consumer_id, b"*.>")
                .await
                .expect("subscribe all");
            subs.extend([orders, pay, all]);
        }
        conns.push(c);
    }

    publish_fixture(&admin, stream_id).await;

    let got = receive_each(&mut subs, CONNS * CONSUMERS_PER_CONN * PER_CONSUMER).await;
    server.shutdown().await;
    for (i, got) in got.chunks(3).enumerate() {
        assert_outcome(&format!("consumer {i}"), got);
    }
}

async fn setup(admin: &Client, stream: &[u8], consumer: &[u8]) -> (u32, u32) {
    let stream_id = StreamBuilder::new(stream)
        .filter(b"*.>")
        .create(admin)
        .await
        .expect("stream");

    // ONE consumer, wide open. Every narrowing below is subscription-side.
    // Fanout: each subscription sees everything its own filter accepts,
    // instead of the three splitting one copy between them.
    let consumer_id = ConsumerBuilder::new(consumer)
        .ack_policy(AckPolicy::Explicit)
        .deliver_mode(DeliverMode::Fanout)
        .max_inflight(1_000)
        .ack_wait_ms(30_000)
        .create(admin, stream_id)
        .await
        .expect("consumer");

    (stream_id, consumer_id)
}

async fn publish_fixture(admin: &Client, stream_id: u32) {
    for i in 0..ORDERS {
        admin
            .publish_wait(
                stream_id,
                format!("orders.{i}").as_bytes(),
                Bytes::from("o"),
            )
            .await
            .expect("publish order");
    }
    for i in 0..PAYMENTS {
        admin
            .publish_wait(
                stream_id,
                format!("payments.{i}").as_bytes(),
                Bytes::from("p"),
            )
            .await
            .expect("publish payment");
    }
    // Matches the consumer's `>` and only the widest subscription. If a narrow
    // subscription is handed this one, it is stranded.
    admin
        .publish_wait(stream_id, b"audit.trail", Bytes::from("x"))
        .await
        .expect("publish audit");
}

/// `got` by `orders.*`, `payments.*` and the catch-all: under fanout each has
/// every message that its filter lets through, once.
fn assert_outcome(case: &str, got: &[Vec<Message>]) {
    let subjects = |i: usize| -> Vec<_> {
        got[i].iter().map(|m| String::from_utf8_lossy(m.subject())).collect()
    };
    let due = ["orders.0", "orders.1", "orders.2", "payments.0", "payments.1", "audit.trail"];
    assert_eq!(subjects(0), due[..ORDERS], "[{case}] orders.*");
    assert_eq!(subjects(1), due[ORDERS..ORDERS + PAYMENTS], "[{case}] payments.*");
    assert_eq!(subjects(2), due, "[{case}] the catch-all");
}
