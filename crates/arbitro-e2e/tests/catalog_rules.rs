//! Catalog containment rules — stream ⊃ consumer ⊃ subscription.
//!
//! Every subject a consumer can see must lie inside its stream's filter,
//! and every subject a subscription can see must lie inside its consumer's.
//! Siblings never overlap: two streams cannot claim the same slice, and a
//! consumer cannot nest under another consumer on the same stream.

mod test_helper;
use test_helper::TestServerBuilder;

use arbitro_client_tokio::{
    AckPolicy, Client, ClientError, ConsumerBuilder, DeliverMode, StreamBuilder,
};
use bytes::Bytes;
use std::time::Duration;

// ── Helpers ──────────────────────────────────────────────────────────────

async fn make_stream(client: &Client, name: &[u8], filter: &[u8]) -> u32 {
    StreamBuilder::new(name)
        .filter(filter)
        .create(client)
        .await
        .expect("create_stream must succeed")
}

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

/// Every subject a subscription hands over before it goes quiet.
async fn drain_subjects(sub: &mut arbitro_client_tokio::SubscriptionHandle) -> Vec<String> {
    let mut out = Vec::new();
    while let Ok(Some(msg)) = tokio::time::timeout(Duration::from_millis(400), sub.recv()).await {
        out.push(String::from_utf8_lossy(msg.subject()).into_owned());
        msg.ack();
    }
    out
}

// ═════════════════════════════════════════════════════════════════════════
// STREAM
// ═════════════════════════════════════════════════════════════════════════

/// S1 — a name identifies one stream, so a second create under the same
/// name with a DIFFERENT filter must not be waved through.
#[tokio::test(flavor = "multi_thread")]
async fn recreating_a_stream_with_a_different_filter_is_rejected() {
    let mut server = TestServerBuilder::new().spawn().await;
    let client = server.connect().await;

    make_stream(&client, b"orders", b"orders.>").await;
    let second = StreamBuilder::new(b"orders")
        .filter(b"payments.>")
        .create(&client)
        .await;

    server.shutdown().await;
    assert!(
        second.is_err(),
        "a second `orders` declaring `payments.>` was accepted — the filter \
         it asked for is not the filter it got, and nothing said so"
    );
}

/// S2 — a stream owns a slice of the subject space. An empty filter claims
/// nothing, so the stream can never be reasoned about.
#[tokio::test(flavor = "multi_thread")]
async fn a_stream_must_declare_a_subject_filter() {
    let mut server = TestServerBuilder::new().spawn().await;
    let client = server.connect().await;

    let created = client
        .create_stream(b"nofilter", b"", 0, 0, 0, 1, 0, 0, 0, 0)
        .await;

    server.shutdown().await;
    assert!(
        created.is_err(),
        "a stream with an empty subject filter was created"
    );
}

/// S2 — `>` claims the whole space, which overlaps every other stream by
/// construction and makes S3 unsatisfiable for any second stream.
#[tokio::test(flavor = "multi_thread")]
async fn a_stream_filter_may_not_be_global() {
    let mut server = TestServerBuilder::new().spawn().await;
    let client = server.connect().await;

    let created = StreamBuilder::new(b"global")
        .filter(b">")
        .create(&client)
        .await;

    server.shutdown().await;
    assert!(
        created.is_err(),
        "a stream claiming `>` was created — it owns every subject, so no \
         second stream can ever satisfy the no-overlap rule"
    );
}

/// S3 — two streams claiming the same slice makes "which stream owns this
/// subject" undecidable.
#[tokio::test(flavor = "multi_thread")]
async fn two_streams_may_not_claim_the_same_filter() {
    let mut server = TestServerBuilder::new().spawn().await;
    let client = server.connect().await;

    make_stream(&client, b"orders_a", b"orders.>").await;
    let second = StreamBuilder::new(b"orders_b")
        .filter(b"orders.>")
        .create(&client)
        .await;

    server.shutdown().await;
    assert!(
        second.is_err(),
        "two streams both claiming `orders.>` were created"
    );
}

/// S3 — overlap, not just equality. `orders.premium.>` sits inside
/// `orders.>`, so both claim `orders.premium.1`.
#[tokio::test(flavor = "multi_thread")]
async fn two_streams_may_not_claim_overlapping_filters() {
    let mut server = TestServerBuilder::new().spawn().await;
    let client = server.connect().await;

    make_stream(&client, b"wide", b"orders.>").await;
    let nested = StreamBuilder::new(b"nested")
        .filter(b"orders.premium.>")
        .create(&client)
        .await;

    server.shutdown().await;
    assert!(
        nested.is_err(),
        "`orders.premium.>` was accepted alongside `orders.>` — both own \
         `orders.premium.1` and neither is authoritative"
    );
}

// ═════════════════════════════════════════════════════════════════════════
// CONSUMER
//
// C1 (no two consumers with the same name) is already covered by
// `catalog_invariants::two_consumers_with_the_same_name`.
// ═════════════════════════════════════════════════════════════════════════

/// C2 — consumers on a stream are siblings, not a hierarchy. A consumer
/// whose filter sits inside another's makes delivery ambiguous: the same
/// subject belongs to two independently-acking readers.
#[tokio::test(flavor = "multi_thread")]
async fn a_consumer_may_not_nest_under_another() {
    let mut server = TestServerBuilder::new().spawn().await;
    let client = server.connect().await;
    let stream_id = make_stream(&client, b"nesting", b"orders.>").await;

    make_consumer(&client, stream_id, b"wide", b"orders.>").await;
    let nested = ConsumerBuilder::new(b"nested")
        .filter(b"orders.premium.>")
        .ack_policy(AckPolicy::Explicit)
        .max_inflight(100)
        .deliver_mode(DeliverMode::Fanout)
        .ack_wait_ms(30_000)
        .create(&client, stream_id)
        .await;

    server.shutdown().await;
    assert!(
        nested.is_err(),
        "`orders.premium.>` was accepted under a sibling on `orders.>`"
    );
}

/// C3 — a consumer cannot reach outside the stream that holds it. A filter
/// that leaves the stream's slice can only ever match nothing.
#[tokio::test(flavor = "multi_thread")]
async fn a_consumer_filter_must_stay_inside_its_stream() {
    let mut server = TestServerBuilder::new().spawn().await;
    let client = server.connect().await;
    let stream_id = make_stream(&client, b"scoped", b"orders.>").await;

    let outside = ConsumerBuilder::new(b"stray")
        .filter(b"telemetry.cpu.>")
        .ack_policy(AckPolicy::Explicit)
        .max_inflight(100)
        .deliver_mode(DeliverMode::Fanout)
        .ack_wait_ms(30_000)
        .create(&client, stream_id)
        .await;

    server.shutdown().await;
    assert!(
        outside.is_err(),
        "a consumer on `telemetry.cpu.>` was created inside a stream that \
         only owns `orders.>` — it can never match anything"
    );
}

/// C4 — a consumer that declares no filter takes its stream's, the same
/// way a subscription takes its consumer's (93c08b0).
///
/// Publishing is addressed by stream_id, not by subject match, so a
/// producer can put an out-of-slice subject into the stream. Inheritance is
/// what keeps that from reaching a consumer that never asked for it.
#[tokio::test(flavor = "multi_thread")]
async fn a_consumer_without_a_filter_inherits_the_stream() {
    let mut server = TestServerBuilder::new().spawn().await;
    let client = server.connect().await;
    let stream_id = make_stream(&client, b"inherit", b"orders.>").await;
    let consumer = make_consumer(&client, stream_id, b"reader", b"").await;

    let cc = server.connect().await;
    let mut sub = cc
        .subscribe(stream_id, consumer, b"")
        .await
        .expect("subscribe");

    for subj in [&b"orders.new.1"[..], &b"telemetry.cpu.1"[..]] {
        client
            .publish_wait(stream_id, subj, Bytes::from("x"))
            .await
            .expect("publish");
    }

    let got = drain_subjects(&mut sub).await;
    server.shutdown().await;

    assert_eq!(
        got,
        vec!["orders.new.1".to_string()],
        "a filterless consumer on a stream scoped to `orders.>` should have \
         inherited that scope; it received {got:?}"
    );
}

// ═════════════════════════════════════════════════════════════════════════
// SUBSCRIPTION
//
// B1 (subscription under its consumer) is enforced and covered by
// `catalog_invariants::nested_consumer_filters_are_independent`.
// ═════════════════════════════════════════════════════════════════════════

/// B2 — a subscription cannot reach outside its stream either. With C3 in
/// place this is implied by transitivity, but it is pinned separately so a
/// regression in C3 shows up as two failures, not one.
#[tokio::test(flavor = "multi_thread")]
async fn a_subscription_filter_must_stay_inside_its_stream() {
    let mut server = TestServerBuilder::new().spawn().await;
    let client = server.connect().await;
    let stream_id = make_stream(&client, b"substream", b"orders.>").await;
    let consumer = make_consumer(&client, stream_id, b"reader", b"").await;

    let cc = server.connect().await;
    let outside = cc.subscribe(stream_id, consumer, b"telemetry.cpu.>").await;

    server.shutdown().await;
    assert!(
        outside.is_err(),
        "a subscription on `telemetry.cpu.>` was accepted on a stream that \
         only owns `orders.>`"
    );
}

/// B3 — subscribe checks BOTH ancestors, not just the nearest one. Here the
/// filter is legal against the consumer and illegal against the stream, so
/// a check that only consults the consumer lets it through.
#[tokio::test(flavor = "multi_thread")]
async fn subscribe_validates_against_stream_and_consumer_together() {
    let mut server = TestServerBuilder::new().spawn().await;
    let client = server.connect().await;
    let stream_id = make_stream(&client, b"bothcheck", b"orders.>").await;

    // Consumer declares nothing, so the consumer-side check cannot reject
    // anything on its own — only the stream can.
    let consumer = make_consumer(&client, stream_id, b"reader", b"").await;

    let cc = server.connect().await;
    let outside = cc.subscribe(stream_id, consumer, b"payments.>").await;

    server.shutdown().await;
    assert!(
        outside.is_err(),
        "`payments.>` passed because the consumer declared no filter — the \
         stream's `orders.>` was never consulted"
    );
}

// ── Upsert ───────────────────────────────────────────────────────────────

async fn upsert_consumer(client: &Client, stream: u32, name: &[u8]) -> Result<bool, ClientError> {
    client.upsert_consumer(stream, name, name, b"", 100, 1, 0, 0, 30_000, 0).await
}

#[tokio::test(flavor = "multi_thread")]
async fn an_upsert_tells_whether_it_was_new() {
    let mut server = TestServerBuilder::new().spawn().await;
    let client = server.connect().await;
    let orders = || StreamBuilder::new(b"orders").filter(b"orders.>");
    assert!(orders().upsert(&client).await.unwrap());
    assert!(!orders().upsert(&client).await.unwrap());

    let stream = make_stream(&client, b"orders", b"orders.>").await;
    assert!(upsert_consumer(&client, stream, b"reader").await.unwrap());
    assert!(!upsert_consumer(&client, stream, b"reader").await.unwrap());
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_upsert_that_is_refused_is_not_taken_for_one_that_exists() {
    let mut server = TestServerBuilder::new().max_consumers_per_conn(1).spawn().await;
    let client = server.connect().await;
    let stream = make_stream(&client, b"orders", b"orders.>").await;
    upsert_consumer(&client, stream, b"first").await.unwrap();
    let second = upsert_consumer(&client, stream, b"second").await;
    assert!(second.is_err(), "{second:?}, and there is no such consumer");
    server.shutdown().await;
}

// ── The verdict must reach the client intact ─────────────────────────────
//
// Every rule above pins only THAT a creation was refused. The code carrying
// the refusal went unchecked, and it was wrong: a stream refused for
// claiming `>` came back as StreamAlreadyExists, sending whoever hit it
// hunting a duplicate that did not exist; a subscription refused for
// reaching outside its consumer came back as InvalidLength.
//
// These pin the code itself, so the mapping cannot collapse again.

async fn rejection_code<T: std::fmt::Debug>(result: Result<T, ClientError>) -> u16 {
    match result {
        Err(ClientError::Broker { code }) => code.as_u16(),
        other => panic!("expected a broker rejection, got {other:?}"),
    }
}

#[tokio::test]
async fn a_global_stream_filter_is_named_as_a_filter_problem() {
    use arbitro_proto::error::ErrorCode;
    let mut server = TestServerBuilder::new().spawn().await;
    let client = server.connect().await;

    let code = rejection_code(
        StreamBuilder::new(b"global_code")
            .filter(b">")
            .create(&client)
            .await,
    )
    .await;

    server.shutdown().await;
    assert_eq!(
        code,
        ErrorCode::InvalidStreamFilter.as_u16(),
        "a stream refused for claiming `>` must say so — StreamAlreadyExists \
         sends the caller hunting a duplicate that does not exist"
    );
}

#[tokio::test]
async fn an_overlapping_stream_filter_is_named_as_a_conflict() {
    use arbitro_proto::error::ErrorCode;
    let mut server = TestServerBuilder::new().spawn().await;
    let client = server.connect().await;

    make_stream(&client, b"orders_a", b"orders.>").await;
    let code = rejection_code(
        StreamBuilder::new(b"orders_b")
            .filter(b"orders.premium.>")
            .create(&client)
            .await,
    )
    .await;

    server.shutdown().await;
    assert_eq!(
        code,
        ErrorCode::StreamFilterConflict.as_u16(),
        "the filter is well-formed; what fails is that a peer already owns \
         subjects inside it — a different problem from an unusable filter"
    );
}

#[tokio::test]
async fn a_consumer_reaching_outside_its_stream_is_named_as_a_filter_problem() {
    use arbitro_proto::error::ErrorCode;
    let mut server = TestServerBuilder::new().spawn().await;
    let client = server.connect().await;

    let sid = make_stream(&client, b"orders_c", b"orders.>").await;
    let code = rejection_code(
        ConsumerBuilder::new(b"wide")
            .filter(b"payments.>")
            .ack_policy(AckPolicy::Explicit)
            .max_inflight(100)
            .deliver_mode(DeliverMode::Fanout)
            .ack_wait_ms(30_000)
            .create(&client, sid)
            .await,
    )
    .await;

    server.shutdown().await;
    assert_eq!(
        code,
        ErrorCode::InvalidConsumerFilter.as_u16(),
        "the filter is what was refused, so the code must point at the \
         filter and not at the rest of the config"
    );
}
