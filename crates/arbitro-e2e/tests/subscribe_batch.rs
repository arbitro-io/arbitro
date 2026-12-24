//! `SubscribeBatch` — N subscriptions in ONE round-trip.
//!
//! The sibling fan-out itself is pinned by `one_consumer_many_filters`; what
//! is new here is that opening the siblings in a single frame reaches the
//! same place as opening them one at a time.
//!
//! The failure shape matters as much as the happy path. A filter outside the
//! consumer's slice must come back naming ITS index — that is the whole
//! point of a per-entry verdict — while its legal peers stay open.

mod test_helper;
use test_helper::{raw_connection, read_frame, receive_each, TestServerBuilder};

use arbitro_client_tokio::{AckPolicy, Client, ConsumerBuilder, DeliverMode, Message, StreamBuilder};
use bytes::Bytes;

async fn make_stream(client: &Client, name: &[u8], filter: &[u8]) -> u32 {
    StreamBuilder::new(name)
        .filter(filter)
        .create(client)
        .await
        .expect("create_stream must succeed")
}

/// Fanout consumer. Every narrowing is
/// subscription-side, and each sibling is owed its own copy; queue mode
/// would split the fixture between them instead.
async fn make_consumer(client: &Client, stream_id: u32, name: &[u8], filter: &[u8]) -> u32 {
    ConsumerBuilder::new(name)
        .filter(filter)
        .ack_policy(AckPolicy::Explicit)
        .max_inflight(100)
        .deliver_mode(DeliverMode::Fanout)
        .ack_wait_ms(30_000)
        .create(client, stream_id)
        .await
        .expect("create_consumer must succeed")
}

fn subjects(messages: &[Message]) -> Vec<&[u8]> {
    messages.iter().map(Message::subject).collect()
}

/// Three filtered siblings opened in one frame split exactly as three
/// separate subscribes would — distinct ids, and each seeing only its own.
#[tokio::test(flavor = "multi_thread")]
async fn one_frame_opens_every_filtered_sibling() {
    let mut server = TestServerBuilder::new().spawn().await;
    let client = server.connect().await;

    let stream_id = make_stream(&client, b"orders", b"orders.>").await;
    let consumer_id = make_consumer(&client, stream_id, b"triage", b"orders.>").await;

    let outcome = client
        .subscribe_batch(
            stream_id,
            consumer_id,
            vec![
                b"orders.new.*".to_vec(),
                b"orders.paid.*".to_vec(),
                // Empty — inherits the consumer's filter, as a single
                // subscribe does.
                Vec::new(),
            ],
        )
        .await
        .expect("a batch of legal filters must be accepted");

    assert!(
        outcome.rejected.is_empty(),
        "legal filters were refused: {:?}",
        outcome.rejected
    );
    assert_eq!(outcome.accepted.len(), 3, "one handle per entry, in order");

    let published = [&b"orders.new.1"[..], b"orders.new.2", b"orders.paid.1", b"orders.audit.trail"];
    for subject in published {
        client
            .publish_wait(stream_id, subject, Bytes::from_static(b"x"))
            .await
            .expect("publish");
    }

    let mut subs = outcome.accepted;
    let got = receive_each(&mut subs, 7).await;
    server.shutdown().await;

    assert_eq!(subjects(&got[0]), published[..2], "orders.new.*");
    assert_eq!(subjects(&got[1]), published[2..3], "orders.paid.*");
    assert_eq!(subjects(&got[2]), published, "the inherited catch-all");
}

/// A filter that escapes the consumer's slice is refused ALONE, by index,
/// and its peers stay open. Rolling the whole batch back would cost more
/// than it buys, and would hide which entry was actually wrong.
#[tokio::test(flavor = "multi_thread")]
async fn a_refused_entry_names_its_index_and_spares_its_peers() {
    let mut server = TestServerBuilder::new().spawn().await;
    let client = server.connect().await;

    let stream_id = make_stream(&client, b"orders", b"orders.>").await;
    // Deliberately narrow: an `orders.paid.*` sibling escapes `orders.new.>`.
    let consumer_id = make_consumer(&client, stream_id, b"narrow", b"orders.new.>").await;

    let outcome = client
        .subscribe_batch(
            stream_id,
            consumer_id,
            vec![
                b"orders.new.a".to_vec(),
                b"orders.paid.*".to_vec(),
                b"orders.new.b".to_vec(),
            ],
        )
        .await
        .expect("a per-entry refusal must not fail the whole call");

    server.shutdown().await;

    assert_eq!(
        outcome.rejected.len(),
        1,
        "expected exactly one refusal, got {:?}",
        outcome.rejected
    );
    assert_eq!(
        outcome.rejected[0].index, 1,
        "the refusal named the wrong entry"
    );
    assert_eq!(
        outcome.rejected[0].code,
        arbitro_proto::error::ErrorCode::InvalidSubscriptionFilter.as_u16(),
        "a filter outside the consumer must be refused as such"
    );
    assert_eq!(
        outcome.accepted.len(),
        2,
        "a single bad entry took the whole batch down"
    );
}

/// A hundred at once — the scenario the batch exists for. Three entries can
/// collide by luck; a hundred cannot.
#[tokio::test(flavor = "multi_thread")]
async fn a_hundred_subscriptions_in_one_frame_keep_their_own_ids() {
    let mut server = TestServerBuilder::new().spawn().await;
    let client = server.connect().await;

    let stream_id = make_stream(&client, b"tenants", b"tenants.>").await;
    let consumer_id = make_consumer(&client, stream_id, b"fanout", b"tenants.>").await;

    let filters: Vec<Vec<u8>> = (0..100)
        .map(|i| format!("tenants.t{i}.>").into_bytes())
        .collect();
    let outcome = client
        .subscribe_batch(stream_id, consumer_id, filters)
        .await
        .expect("a hundred legal filters must be accepted");

    assert!(
        outcome.rejected.is_empty(),
        "legal filters were refused: {:?}",
        outcome.rejected
    );
    assert_eq!(outcome.accepted.len(), 100);

    for i in 0..100 {
        client
            .publish_wait(
                stream_id,
                format!("tenants.t{i}.evt").as_bytes(),
                Bytes::from_static(b"x"),
            )
            .await
            .expect("publish");
    }

    let mut subs = outcome.accepted;
    let got = receive_each(&mut subs, 100).await;
    server.shutdown().await;

    for (i, got) in got.iter().enumerate() {
        assert_eq!(subjects(got), [format!("tenants.t{i}.evt").as_bytes()], "subscription {i}");
    }
}

/// Raw, because the client asks for one consumer at a time. Streams made one
/// after the other are of different shards, and what is refused is in between.
#[tokio::test(flavor = "multi_thread")]
async fn one_frame_for_two_shards_answers_for_each_entry() {
    use arbitro_proto::action::Action;
    use arbitro_proto::error::ErrorCode;
    use arbitro_proto::v2::cold::{ColdBody, RepSubscribeBatch, Subscribe, SubscribeBatch};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut server = TestServerBuilder::new().shard_count(2).spawn().await;
    let client = server.connect().await;
    let left = make_stream(&client, b"left", b"left.>").await;
    let right = make_stream(&client, b"right", b"right.>").await;
    let on_left = make_consumer(&client, left, b"left", b"").await;
    let on_right = make_consumer(&client, right, b"right", b"").await;

    let asked = [(1, on_left), (2, u32::MAX), (3, on_right), (1, on_right), (4, on_left)];
    let entry = |(subscription_id, consumer_id)| Subscribe {
        consumer_id,
        subscription_id,
        filters: Vec::new(),
    };
    let entries = asked.into_iter().map(entry).collect();
    let mut raw = raw_connection(&server.addr).await;
    raw.write_all(&SubscribeBatch { entries }.encode(1)).await.unwrap();
    let (action, body) = read_frame(&mut raw).await.expect("an answer");
    assert_eq!(action, Action::RepSubscribeBatch.as_u16());
    let answer = RepSubscribeBatch::decode_body(&body).unwrap();
    let refused: Vec<_> = answer.errors.iter().map(|e| (e.subscription_id, e.code)).collect();
    let not_found = ErrorCode::ConsumerNotFound.as_u16();
    let twice = ErrorCode::InvalidSubscriptionFilter.as_u16();
    assert_eq!((answer.ok, refused), (3, vec![(2, not_found), (1, twice)]));

    client.publish_wait(left, b"left.a", Bytes::from_static(b"x")).await.expect("publish");
    client.publish_wait(right, b"right.a", Bytes::from_static(b"x")).await.expect("publish");
    let mut got = Vec::new();
    let has = |got: &[u8], subject: &[u8]| got.windows(subject.len()).any(|of| of == subject);
    let from_both = async {
        while !(has(&got, b"left.a") && has(&got, b"right.a")) {
            assert_ne!(raw.read_buf(&mut got).await.unwrap(), 0, "hung up on");
        }
    };
    let waited = tokio::time::timeout(std::time::Duration::from_secs(5), from_both).await;
    waited.expect("a delivery from each shard");
    server.shutdown().await;
}

/// There is no batch to close them. One copy of the match tables for each kept
/// the shard busy for seconds, so the first takes those right behind it along.
/// The rate limit shows it: it is a second until the fifth is read.
#[tokio::test(flavor = "multi_thread")]
async fn those_that_wait_to_be_closed_are_closed_with_the_first() {
    use arbitro_proto::action::Action;
    use arbitro_proto::v2::cold::{ColdBody, Subscribe, SubscribeBatch, Unsubscribe};
    use arbitro_proto::v2::egress::rep_frame::RepOkFrame;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use zerocopy::IntoBytes;
    let ok = Action::RepOk.as_u16();
    let mut server = TestServerBuilder::new().max_ops_per_sec(5).spawn().await;
    let client = server.connect().await;
    let stream = make_stream(&client, b"s", b"s.>").await;
    let one = make_consumer(&client, stream, b"one", b"").await;
    let two = make_consumer(&client, stream, b"two", b"").await;

    let of = |id| if id > 5 { two } else { one };
    let entries = (1..=8).map(|id| Subscribe {
        consumer_id: of(id),
        subscription_id: id,
        filters: vec![format!("s.{id}").into_bytes()],
    });
    let mut raw = raw_connection(&server.addr).await;
    raw.write_all(&SubscribeBatch { entries: entries.collect() }.encode(1)).await.unwrap();
    let opened = read_frame(&mut raw).await.expect("an answer").0;
    assert_eq!(opened, Action::RepSubscribeBatch.as_u16());

    let close = |id, consumer_id| Unsubscribe { consumer_id, subscription_id: Some(id) };
    let mut row = Vec::new();
    for id in 1..=7 {
        let consumer_id = if id == 3 { u32::MAX } else { of(id) };
        row.extend_from_slice(&close(id, consumer_id).encode(100 + u64::from(id)));
    }
    raw.write_all(&row).await.unwrap();
    for (seq, answer) in [(101, "ok"), (102, "ok"), (103, "refused"), (104, "ok")] {
        let (action, body) = read_frame(&mut raw).await.expect("an answer");
        assert_eq!((&body[..8], action == ok), (&u64::to_le_bytes(seq)[..], answer == "ok"));
    }
    for subject in [b"s.7", b"s.8"] {
        client.publish_wait(stream, subject, Bytes::from_static(b"x")).await.expect("publish");
    }
    let mut got = Vec::new();
    let has = |got: &[u8], what: &[u8]| got.windows(what.len()).any(|of| of == what);
    let last = RepOkFrame::new(107, 107);
    let the_rest = async {
        while !(has(&got, b"s.8") && has(&got, last.as_bytes())) {
            assert_ne!(raw.read_buf(&mut got).await.unwrap(), 0, "hung up on");
        }
    };
    let waited = tokio::time::timeout(std::time::Duration::from_secs(5), the_rest).await;
    waited.expect("an answer to each, and what nobody closed");
    server.shutdown().await;
    assert!(!has(&got, b"s.7"), "it waited for its turn");
}

/// The row is for two shards, and one of its frames names the consumer of
/// another: that one closes nothing, also when it is read ahead of its turn.
#[tokio::test(flavor = "multi_thread")]
async fn a_row_for_two_shards_closes_each_where_it_is() {
    use arbitro_proto::action::Action;
    use arbitro_proto::v2::cold::{ColdBody, Subscribe, Unsubscribe};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut server = TestServerBuilder::new().shard_count(2).spawn().await;
    let client = server.connect().await;
    let left = make_stream(&client, b"left", b"left.>").await;
    let right = make_stream(&client, b"right", b"right.>").await;
    let on_left = make_consumer(&client, left, b"left", b"").await;
    let on_right = make_consumer(&client, right, b"right", b"").await;

    let mut row = Vec::new();
    for (id, consumer_id) in [(1, on_left), (2, on_right), (3, on_right), (4, on_right)] {
        let filters = if id == 1 { vec![] } else { vec![format!("right.{id}").into_bytes()] };
        row.extend_from_slice(&Subscribe { consumer_id, subscription_id: id, filters }.encode(1));
    }
    for (id, consumer_id) in [(1, on_left), (3, on_right), (2, on_left), (2, on_right)] {
        let close = Unsubscribe { consumer_id, subscription_id: Some(id) };
        row.extend_from_slice(&close.encode(1));
    }
    let mut raw = raw_connection(&server.addr).await;
    raw.write_all(&row).await.unwrap();
    for frame in 0..8 {
        let action = read_frame(&mut raw).await.expect("an answer").0;
        assert_eq!(action, Action::RepOk.as_u16(), "frame {frame}");
    }
    for subject in [b"right.2", b"right.3", b"right.4"] {
        client.publish_wait(right, subject, Bytes::from_static(b"x")).await.expect("publish");
    }
    let mut got = Vec::new();
    let has = |got: &[u8], what: &[u8]| got.windows(what.len()).any(|of| of == what);
    let what_is_open = async {
        while !has(&got, b"right.4") {
            assert_ne!(raw.read_buf(&mut got).await.unwrap(), 0, "hung up on");
        }
    };
    let waited = tokio::time::timeout(std::time::Duration::from_secs(5), what_is_open).await;
    waited.expect("what nobody closed");
    server.shutdown().await;
    assert_eq!((has(&got, b"right.2"), has(&got, b"right.3")), (false, false));
}

/// A connection has as many subscriptions open as it is counted for.
#[tokio::test(flavor = "multi_thread")]
async fn only_what_is_closed_is_no_longer_counted() {
    use arbitro_proto::action::Action;
    use arbitro_proto::error::ErrorCode;
    use arbitro_proto::v2::cold::{ColdBody, Subscribe, Unsubscribe};
    use tokio::io::AsyncWriteExt;
    let mut server = TestServerBuilder::new().max_subscriptions_per_conn(2).spawn().await;
    let client = server.connect().await;
    let stream = make_stream(&client, b"s", b"s.>").await;
    let one = make_consumer(&client, stream, b"one", b"").await;
    let two = make_consumer(&client, stream, b"two", b"").await;

    let open = |subscription_id, consumer_id| {
        Subscribe { consumer_id, subscription_id, filters: vec![] }.encode(1)
    };
    let close = |subscription_id, consumer_id| {
        Unsubscribe { consumer_id, subscription_id: Some(subscription_id) }.encode(1)
    };
    let mut raw = raw_connection(&server.addr).await;
    let mut answers = async |all: &[(&str, Bytes, Option<ErrorCode>)]| {
        for (what, frame, refused) in all {
            raw.write_all(frame).await.unwrap();
            let (action, body) = read_frame(&mut raw).await.expect("an answer");
            let code = body.get(8..10).map(|code| u16::from_le_bytes([code[0], code[1]]));
            assert_eq!(code.and_then(ErrorCode::from_u16), *refused, "{what}");
            assert_eq!(action == Action::RepOk.as_u16(), refused.is_none(), "{what}");
        }
    };
    let (full, taken) =
        (Some(ErrorCode::InvalidEntryCount), Some(ErrorCode::InvalidSubscriptionFilter));
    answers(&[
        ("the first", open(1, one), None),
        ("the second", open(2, one), None),
        ("closed for another consumer", close(2, two), None),
        ("so it is still open", open(3, one), full),
        ("its id is taken", open(2, two), taken),
        ("closed", close(2, one), None),
        ("there is room", open(3, one), None),
        ("for one", open(4, one), full),
    ])
    .await;

    // Nobody closes those of a consumer that is gone.
    client.delete_consumer(one).await.expect("delete consumer");
    answers(&[
        ("its id is free", open(1, two), None),
        ("room for both", open(5, two), None),
        ("not for three", open(6, two), full),
        ("no consumer to close it for", close(3, one), Some(ErrorCode::ConsumerNotFound)),
    ])
    .await;
    server.shutdown().await;
}
