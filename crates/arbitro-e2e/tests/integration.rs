mod test_helper;
use test_helper::{receive_each, TestServer, TestServerBuilder};

use arbitro_client_tokio::{AckPolicy, BatchEntry, ConsumerBuilder, DeliverMode, StreamBuilder};
use bytes::Bytes;
use std::time::Duration;

// ── Lifecycle ─────────────────────────────────────────────────────────────────

#[tokio::test]
async fn test_create_stream() {
    let mut server = TestServerBuilder::new().spawn().await;
    let client = server.connect().await;
    StreamBuilder::new(b"orders")
        .filter(b"orders.>")
        .create(&client)
        .await
        .unwrap();
    server.shutdown().await;
}

#[tokio::test]
async fn test_create_consumer() {
    let mut server = TestServerBuilder::new().spawn().await;
    let client = server.connect().await;
    let sid = StreamBuilder::new(b"orders")
        .filter(b"orders.>")
        .create(&client)
        .await
        .unwrap();
    ConsumerBuilder::new(b"worker")
        .ack_policy(AckPolicy::None)
        .deliver_mode(DeliverMode::Fanout)
        .create(&client, sid)
        .await
        .unwrap();
    server.shutdown().await;
}

#[tokio::test]
async fn test_list_streams() {
    let mut server = TestServerBuilder::new().spawn().await;
    let client = server.connect().await;
    for name in [b"orders".as_slice(), b"payments", b"events"] {
        StreamBuilder::new(name)
            .filter(&[name, b".>"].concat())
            .create(&client)
            .await
            .unwrap();
    }
    let resp = client.list_streams(0, 1000).await.unwrap();
    assert_eq!(TestServer::stream_count(&resp), 3);
    server.shutdown().await;
}

/// The page was ignored: a client that goes on until one is not full never
/// came to the end.
#[tokio::test]
async fn a_list_comes_in_the_pages_that_were_asked_for() {
    let mut server = TestServerBuilder::new().spawn().await;
    let client = server.connect().await;
    let mut stream = 0;
    for name in [b"a", b"b", b"c"] {
        stream = StreamBuilder::new(name).filter(name).create(&client).await.unwrap();
    }
    for name in [b"x", b"y", b"z"] {
        ConsumerBuilder::new(name)
            .ack_policy(AckPolicy::Explicit)
            .max_inflight(1)
            .deliver_mode(DeliverMode::Fanout)
            .create(&client, stream)
            .await
            .unwrap();
    }
    for (offset, left) in [(0, 2), (2, 1), (3, 0)] {
        let streams = client.list_streams(offset, 2).await.unwrap();
        let consumers = client.list_consumers(stream, offset, 2).await.unwrap();
        let listed = (TestServer::stream_count(&streams), TestServer::consumer_count(&consumers));
        assert_eq!(listed, (left, left), "from {offset}");
    }
    server.shutdown().await;
}

#[tokio::test]
async fn test_list_streams_empty() {
    let mut server = TestServerBuilder::new().spawn().await;
    let client = server.connect().await;
    let resp = client.list_streams(0, 1000).await.unwrap();
    assert_eq!(TestServer::stream_count(&resp), 0);
    server.shutdown().await;
}

#[tokio::test]
async fn test_publish_ack_cycle() {
    let mut server = TestServerBuilder::new().spawn().await;
    let client = server.connect().await;

    let sid = StreamBuilder::new(b"orders")
        .filter(b"orders.>")
        .create(&client)
        .await
        .unwrap();
    let cid = ConsumerBuilder::new(b"worker")
        .ack_policy(AckPolicy::Explicit)
        .max_inflight(1000)
        .deliver_mode(DeliverMode::Fanout)
        .create(&client, sid)
        .await
        .unwrap();
    let mut sub = client.subscribe(sid, cid, b"").await.unwrap();

    let entries: Vec<BatchEntry<'_>> = (0..100)
        .map(|_| BatchEntry::new(b"orders.new", Bytes::copy_from_slice(b"test-payload")))
        .collect();
    client
        .publish_batch_wait(sid, &entries)
        .await
        .expect("publish_batch");

    for _ in 0..100 {
        let msg = sub.recv().await.unwrap();
        msg.ack();
    }
    server.shutdown().await;
}

#[tokio::test]
async fn test_publish_batch() {
    let mut server = TestServerBuilder::new().spawn().await;
    let client = server.connect().await;
    let sid = StreamBuilder::new(b"batch")
        .filter(b"batch.>")
        .create(&client)
        .await
        .unwrap();
    let entries: Vec<BatchEntry<'_>> = (0..1000)
        .map(|_| BatchEntry::new(b"batch.msg", Bytes::copy_from_slice(b"data")))
        .collect();
    client
        .publish_batch_wait(sid, &entries)
        .await
        .expect("publish_batch");
    server.shutdown().await;
}

#[tokio::test]
async fn test_fanout_delivery() {
    let mut server = TestServerBuilder::new().spawn().await;
    let client = server.connect().await;
    let sid = StreamBuilder::new(b"fanout")
        .filter(b"fanout.evt")
        .create(&client)
        .await
        .unwrap();

    let mut subs = Vec::new();
    for i in 0..3u32 {
        let name = format!("fan-{i}");
        let group = format!("group-{i}");
        let cid = ConsumerBuilder::new(name.as_bytes())
            .group(group.as_bytes())
            .ack_policy(AckPolicy::None)
            .deliver_mode(DeliverMode::Fanout)
            .create(&client, sid)
            .await
            .unwrap();
        subs.push(client.subscribe(sid, cid, b"").await.unwrap());
    }

    for i in 0..10u32 {
        let payload = format!("msg-{i}");
        client
            .publish_wait(
                sid,
                b"fanout.evt",
                Bytes::copy_from_slice(payload.as_bytes()),
            )
            .await
            .expect("publish");
    }

    for (idx, sub) in subs.iter_mut().enumerate() {
        for j in 0..10 {
            assert!(
                sub.recv().await.is_some(),
                "consumer {idx} should receive msg {j}"
            );
        }
    }
    server.shutdown().await;
}

#[tokio::test]
async fn test_nack_redelivery() {
    let mut server = TestServerBuilder::new().spawn().await;
    let client = server.connect().await;
    let sid = StreamBuilder::new(b"nack_test")
        .filter(b"nack.msg")
        .create(&client)
        .await
        .unwrap();
    let cid = ConsumerBuilder::new(b"nacker")
        .ack_policy(AckPolicy::Explicit)
        .max_inflight(100)
        .deliver_mode(DeliverMode::Fanout)
        .create(&client, sid)
        .await
        .unwrap();
    let mut sub = client.subscribe(sid, cid, b"").await.unwrap();

    client
        .publish_wait(sid, b"nack.msg", Bytes::copy_from_slice(b"data"))
        .await
        .expect("publish");
    let msg = sub.recv().await.unwrap();
    msg.nack();
    assert!(
        sub.recv().await.is_some(),
        "nacked message should be re-delivered"
    );
    server.shutdown().await;
}

#[tokio::test]
async fn test_replay_publish_then_subscribe() {
    let mut server = TestServerBuilder::new().spawn().await;
    let client = server.connect().await;
    let sid = StreamBuilder::new(b"replay")
        .filter(b"replay.>")
        .create(&client)
        .await
        .unwrap();

    let entries: Vec<BatchEntry<'_>> = (0..500)
        .map(|_| BatchEntry::new(b"replay.evt", Bytes::copy_from_slice(b"data")))
        .collect();
    client
        .publish_batch_wait(sid, &entries)
        .await
        .expect("publish_batch");

    let cid = ConsumerBuilder::new(b"replayer")
        .ack_policy(AckPolicy::None)
        .deliver_mode(DeliverMode::Fanout)
        .create(&client, sid)
        .await
        .unwrap();
    let mut sub = client.subscribe(sid, cid, b"").await.unwrap();

    let mut prev_seq = 0u64;
    for i in 0..500 {
        let msg = sub.recv().await.unwrap();
        assert!(
            msg.seq > prev_seq,
            "msg {i}: seqs must be monotonic: {} <= {}",
            msg.seq,
            prev_seq
        );
        prev_seq = msg.seq;
    }
    server.shutdown().await;
}

#[tokio::test]
async fn test_gate_auto_delivery_smoke() {
    let mut server = TestServerBuilder::new().spawn().await;
    let client = server.connect().await;
    let sid = StreamBuilder::new(b"gate_smoke")
        .filter(b"gate.evt")
        .create(&client)
        .await
        .unwrap();
    let cid = ConsumerBuilder::new(b"gater")
        .ack_policy(AckPolicy::Explicit)
        .max_inflight(100)
        .deliver_mode(DeliverMode::Fanout)
        .create(&client, sid)
        .await
        .unwrap();
    let mut sub = client.subscribe(sid, cid, b"").await.unwrap();

    for round in 0..3u32 {
        for i in 0..5u32 {
            let payload = format!("r{round}-{i}");
            client
                .publish_wait(sid, b"gate.evt", Bytes::copy_from_slice(payload.as_bytes()))
                .await
                .expect("publish");
        }
        for _ in 0..5 {
            let msg = sub.recv().await.unwrap();
            msg.ack();
        }
    }
    server.shutdown().await;
}

#[tokio::test]
async fn test_fanout_same_connection() {
    let mut server = TestServerBuilder::new().spawn().await;
    let client = server.connect().await;
    let sid = StreamBuilder::new(b"fsc")
        .filter(b"fsc.evt")
        .create(&client)
        .await
        .unwrap();

    let mut subs = Vec::new();
    for i in 0..3u32 {
        let name = format!("fsc-{i}");
        let group = format!("fsc-grp-{i}");
        let cid = ConsumerBuilder::new(name.as_bytes())
            .group(group.as_bytes())
            .ack_policy(AckPolicy::Explicit)
            .max_inflight(100)
            .deliver_mode(DeliverMode::Fanout)
            .create(&client, sid)
            .await
            .unwrap();
        subs.push(client.subscribe(sid, cid, b"").await.unwrap());
    }

    for i in 0..10u32 {
        client
            .publish_wait(sid, b"fsc.evt", Bytes::copy_from_slice(&i.to_le_bytes()))
            .await
            .expect("publish");
    }

    let got = receive_each(&mut subs, 30).await;
    let counts: Vec<usize> = got.iter().map(Vec::len).collect();
    assert_eq!(counts, [10, 10, 10]);
    server.shutdown().await;
}

#[tokio::test]
async fn test_queue_same_connection() {
    let mut server = TestServerBuilder::new().spawn().await;
    let client = server.connect().await;
    let sid = StreamBuilder::new(b"qsc")
        .filter(b"qsc.job")
        .create(&client)
        .await
        .unwrap();

    // deliver_mode=1 (Queue) + shared group → round-robin.
    let cid1 = ConsumerBuilder::new(b"qsc-w1")
        .group(b"qsc-group")
        .ack_policy(AckPolicy::Explicit)
        .max_inflight(100)
        .create(&client, sid)
        .await
        .unwrap();
    let cid2 = ConsumerBuilder::new(b"qsc-w2")
        .group(b"qsc-group")
        .ack_policy(AckPolicy::Explicit)
        .max_inflight(100)
        .create(&client, sid)
        .await
        .unwrap();

    let mut sub1 = client.subscribe(sid, cid1, b"").await.unwrap();
    let mut sub2 = client.subscribe(sid, cid2, b"").await.unwrap();

    for i in 0..10u32 {
        client
            .publish_wait(sid, b"qsc.job", Bytes::copy_from_slice(&i.to_le_bytes()))
            .await
            .expect("publish");
    }

    let got = receive_each([&mut sub1, &mut sub2], 10).await;
    let seqs: std::collections::HashSet<u64> = got.iter().flatten().map(|m| m.seq).collect();
    assert_eq!((got[0].len() + got[1].len(), seqs.len()), (10, 10), "each one once");
    server.shutdown().await;
}

#[tokio::test]
async fn test_fanout_filtered_same_connection() {
    let mut server = TestServerBuilder::new().spawn().await;
    let client = server.connect().await;
    let sid = StreamBuilder::new(b"ffsc")
        .filter(b"*.>")
        .create(&client)
        .await
        .unwrap();

    let cid_a = ConsumerBuilder::new(b"ffsc-a")
        .group(b"ga")
        .ack_policy(AckPolicy::Explicit)
        .max_inflight(100)
        .deliver_mode(DeliverMode::Fanout)
        .create(&client, sid)
        .await
        .unwrap();
    let mut sub_a = client.subscribe(sid, cid_a, b"orders.*").await.unwrap();

    let cid_b = ConsumerBuilder::new(b"ffsc-b")
        .group(b"gb")
        .ack_policy(AckPolicy::Explicit)
        .max_inflight(100)
        .deliver_mode(DeliverMode::Fanout)
        .create(&client, sid)
        .await
        .unwrap();
    let mut sub_b = client.subscribe(sid, cid_b, b"payments.*").await.unwrap();

    let cid_c = ConsumerBuilder::new(b"ffsc-c")
        .group(b"gc")
        .ack_policy(AckPolicy::Explicit)
        .max_inflight(100)
        .deliver_mode(DeliverMode::Fanout)
        .create(&client, sid)
        .await
        .unwrap();
    let mut sub_c = client.subscribe(sid, cid_c, b"*.>").await.unwrap();

    for i in 0..3u32 {
        let subj = format!("orders.{i}");
        client
            .publish_wait(sid, subj.as_bytes(), Bytes::copy_from_slice(b"o"))
            .await
            .expect("publish");
    }
    for i in 0..2u32 {
        let subj = format!("payments.{i}");
        client
            .publish_wait(sid, subj.as_bytes(), Bytes::copy_from_slice(b"p"))
            .await
            .expect("publish");
    }

    for _ in 0..3 {
        let msg = tokio::time::timeout(Duration::from_secs(2), sub_a.recv())
            .await
            .expect("A timed out")
            .expect("A closed");
        msg.ack();
    }

    for _ in 0..2 {
        let msg = tokio::time::timeout(Duration::from_secs(2), sub_b.recv())
            .await
            .expect("B timed out")
            .expect("B closed");
        msg.ack();
    }

    for _ in 0..5 {
        let msg = tokio::time::timeout(Duration::from_secs(2), sub_c.recv())
            .await
            .expect("C timed out")
            .expect("C closed");
        msg.ack();
    }
    server.shutdown().await;
}

#[tokio::test]
async fn test_publish_with_reply_delivers_reply_to() {
    let mut server = TestServerBuilder::new().spawn().await;
    let client = server.connect().await;
    let sid = StreamBuilder::new(b"rpc")
        .filter(b"rpc.request")
        .create(&client)
        .await
        .unwrap();
    let cid = ConsumerBuilder::new(b"rpc-worker")
        .ack_policy(AckPolicy::Explicit)
        .max_inflight(100)
        .deliver_mode(DeliverMode::Fanout)
        .create(&client, sid)
        .await
        .unwrap();
    let mut sub = client.subscribe(sid, cid, b"").await.unwrap();

    // Publish with reply_to
    let reply_subject = b"_INBOX.abc123";
    client
        .publish_with_reply(
            sid,
            b"rpc.request",
            reply_subject,
            Bytes::from_static(b"hello"),
        )
        .await
        .unwrap();

    // Consumer should receive the message with reply_to set
    let msg = tokio::time::timeout(Duration::from_secs(3), sub.recv())
        .await
        .expect("timeout")
        .expect("message");
    assert_eq!(msg.subject(), b"rpc.request");
    assert_eq!(msg.reply_to_raw(), reply_subject.as_slice());
    assert_eq!(&msg.payload()[..], b"hello");
    assert!(msg.has_reply_to());
    msg.ack();
    server.shutdown().await;
}

#[tokio::test]
async fn test_publish_without_reply_has_empty_reply_to() {
    let mut server = TestServerBuilder::new().spawn().await;
    let client = server.connect().await;
    let sid = StreamBuilder::new(b"norpc")
        .filter(b"norpc.msg")
        .create(&client)
        .await
        .unwrap();
    let cid = ConsumerBuilder::new(b"norpc-worker")
        .ack_policy(AckPolicy::Explicit)
        .max_inflight(100)
        .deliver_mode(DeliverMode::Fanout)
        .create(&client, sid)
        .await
        .unwrap();
    let mut sub = client.subscribe(sid, cid, b"").await.unwrap();

    // Normal publish (no reply)
    client
        .publish_wait(sid, b"norpc.msg", Bytes::from_static(b"data"))
        .await
        .expect("publish");

    let msg = tokio::time::timeout(Duration::from_secs(3), sub.recv())
        .await
        .expect("timeout")
        .expect("message");
    assert_eq!(msg.subject(), b"norpc.msg");
    assert!(msg.reply_to_raw().is_empty());
    assert!(!msg.has_reply_to());
    assert_eq!(&msg.payload()[..], b"data");
    msg.ack();
    server.shutdown().await;
}

#[tokio::test]
async fn test_graceful_shutdown() {
    let mut server = TestServerBuilder::new().spawn().await;
    let client = server.connect().await;
    StreamBuilder::new(b"shutdown_test")
        .filter(b"shutdown_test.>")
        .create(&client)
        .await
        .unwrap();
    let resp = client.list_streams(0, 1000).await.unwrap();
    assert_eq!(TestServer::stream_count(&resp), 1);
    server.shutdown().await;
}
