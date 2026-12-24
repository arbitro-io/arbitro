//! What `/metrics` says has to be what happened.

mod test_helper;
use std::collections::HashSet;
use std::time::Duration;

use arbitro_client_tokio::{AckPolicy, BatchEntry, ConsumerBuilder, DeliverMode, StreamBuilder};
use bytes::Bytes;
use test_helper::{free_addr, http_get, TestServerBuilder};

/// The samples of `name`, over all shards.
fn total(body: &str, name: &str) -> u64 {
    let of = |line: &&str| line.split(['{', ' ']).next() == Some(name);
    let samples: Vec<&str> = body.lines().filter(of).collect();
    assert!(!samples.is_empty(), "no {name} in:\n{body}");
    let value = |line: &&str| line.rsplit(' ').next().unwrap().parse::<u64>().unwrap();
    samples.iter().map(value).sum()
}

#[tokio::test(flavor = "multi_thread")]
async fn everything_that_goes_through_is_counted() {
    let addr = free_addr();
    let mut server = TestServerBuilder::new().metrics_listen(&addr).spawn().await;
    let client = server.connect().await;
    let stream = StreamBuilder::new(b"m").filter(b"m.>").create(&client).await.unwrap();
    let consumer = ConsumerBuilder::new(b"c")
        .ack_policy(AckPolicy::Explicit)
        .max_inflight(100)
        .deliver_mode(DeliverMode::Fanout)
        .ack_wait_ms(30_000)
        .create(&client, stream)
        .await
        .unwrap();
    let mut sub = client.subscribe(stream, consumer, b"").await.unwrap();

    client.publish_wait(stream, b"m.a", Bytes::from_static(b"1")).await.unwrap();
    let entry = || BatchEntry::new(b"m.a", Bytes::from_static(b"2"));
    client.publish_batch(stream, &[entry(), entry(), entry(), entry()]).unwrap();
    for i in 0..5 {
        let m = tokio::time::timeout(Duration::from_secs(3), sub.recv()).await.unwrap().unwrap();
        if i == 0 {
            m.nack();
        } else {
            m.ack();
        }
    }
    let again = tokio::time::timeout(Duration::from_secs(3), sub.recv()).await.unwrap().unwrap();
    again.ack();

    let mut body = String::new();
    let mut counted = [0; 4];
    // Nothing says when an ack has arrived. It may do so while a page is written,
    // between what is pending and what was acked.
    for _ in 0..50 {
        body = http_get(&addr, "/metrics", "").await;
        counted = ["publish", "deliver", "ack", "nack"]
            .map(|what| total(&body, &format!("arbitro_{what}_total")));
        if counted[2] == 5 && total(&body, "arbitro_ack_pending") == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(counted, [5, 6, 5, 1], "[published, delivered, acked, nacked]");
    assert_eq!(total(&body, "arbitro_streams"), 1);
    assert_eq!(total(&body, "arbitro_consumers"), 1);
    assert_eq!(total(&body, "arbitro_connections"), 1);
    assert_eq!(total(&body, "arbitro_ack_pending"), 0);
    server.shutdown().await;
}

/// The text format wants a metric's `# TYPE` line and all its samples
/// together, once.
#[tokio::test(flavor = "multi_thread")]
async fn every_metric_is_declared_and_in_one_piece() {
    let addr = free_addr();
    let mut server = TestServerBuilder::new().metrics_listen(&addr).spawn().await;
    let answer = http_get(&addr, "/metrics", "").await;
    let (_, body) = answer.split_once("\r\n\r\n").expect("a body");
    let (mut declared, mut current) = (HashSet::new(), "");
    for line in body.lines() {
        if let Some(rest) = line.strip_prefix("# TYPE ") {
            current = rest.split(' ').next().unwrap();
            assert!(declared.insert(current), "{current} is declared twice");
        } else if !line.starts_with('#') {
            let name = line.split(['{', ' ']).next().unwrap();
            assert_eq!(name, current, "a sample outside the group of its metric");
        }
    }
    assert!(!declared.is_empty());
    server.shutdown().await;
}
