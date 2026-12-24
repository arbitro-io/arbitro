//! How the broker hangs up: whoever it leaves hears why, and is never left on
//! a connection that is over.

mod test_helper;
use std::time::{Duration, Instant};

use arbitro_client_tokio::{AckPolicy, ConsumerBuilder, DeliverMode, StreamBuilder};
use arbitro_proto::action::Action;
use arbitro_proto::error::ErrorCode;
use arbitro_proto::v2::cold::{ColdBody, Subscribe};
use arbitro_proto::v2::header::{Header, HEADER_SIZE};
use bytes::Bytes;
use test_helper::{raw_connection, read_frame, TestServerBuilder};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use zerocopy::IntoBytes;

fn frame(action: Action, seq: u64, body: &[u8]) -> Vec<u8> {
    let header = Header::new(action.as_u16(), body.len() as u32, seq);
    [header.as_bytes(), body].concat()
}

/// What the broker says before it hangs up: the error, and the seq of the
/// frame it is about.
async fn last_words(sock: &mut TcpStream) -> (u16, u64) {
    let (action, body) = read_frame(sock).await.expect("the broker says why");
    assert_eq!(action, Action::RepError.as_u16());
    let end = tokio::time::timeout(Duration::from_secs(5), sock.read_u8()).await;
    assert!(end.expect("then it hangs up").is_err(), "nothing comes after it");
    let code = u16::from_le_bytes([body[8], body[9]]);
    (code, u64::from_le_bytes(body[..8].try_into().unwrap()))
}

/// Closing a socket with bytes nobody read resets the connection, and the peer
/// loses what it had not read yet: the very answer to what it did wrong.
#[tokio::test(flavor = "multi_thread")]
async fn a_client_refused_in_the_middle_of_sending_hears_why() {
    let mut server = TestServerBuilder::new().auth_token("right").spawn().await;
    for _ in 0..20 {
        let mut sock = raw_connection(&server.addr).await;
        let mut sent = frame(Action::Auth, 0, b"wrong");
        sent.resize(256 * 1024, 0);
        // The broker may hang up before it is all sent.
        let _ = sock.write_all(&sent).await;
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!(last_words(&mut sock).await.0, ErrorCode::AuthFailed.as_u16());
    }
    server.shutdown().await;
}

/// Its connection stops being read. It used to be read into the memory of the
/// broker instead, for as long as the peer kept sending.
#[tokio::test(flavor = "multi_thread")]
async fn a_flood_over_the_rate_limit_waits_with_its_sender() {
    let mut server = TestServerBuilder::new().max_ops_per_sec(5).spawn().await;
    let mut sock = raw_connection(&server.addr).await;
    let flood = frame(Action::Ping, 1, b"").repeat(2 << 20);
    let sent = tokio::time::timeout(Duration::from_secs(2), sock.write_all(&flood)).await;
    assert!(sent.is_err(), "the broker took {} MiB", flood.len() >> 20);
    // Still served, at its rate.
    assert_eq!(read_frame(&mut sock).await.unwrap().0, Action::Pong.as_u16());
    server.shutdown().await;
}

/// It used to be hung up on without a word: its publisher saw a network
/// problem, and tried again.
#[tokio::test(flavor = "multi_thread")]
async fn a_frame_over_the_limit_is_refused_by_name() {
    let mut server = TestServerBuilder::new().max_frame_size(1024).spawn().await;
    let mut sock = raw_connection(&server.addr).await;
    let sent = frame(Action::Publish, 7, &[0; 200_000]);
    let _ = sock.write_all(&sent).await;
    assert_eq!(last_words(&mut sock).await, (ErrorCode::InvalidLength.as_u16(), 7));
    server.shutdown().await;
}

/// It was always the whole `shutdown_timeout`, 10 s by default.
#[tokio::test(flavor = "multi_thread")]
async fn a_broker_stops_once_everybody_knows() {
    let mut server =
        TestServerBuilder::new().shutdown_timeout(Duration::from_secs(4)).spawn().await;
    let mut sock = raw_connection(&server.addr).await;
    sock.write_all(&frame(Action::Ping, 1, b"")).await.unwrap();
    assert_eq!(read_frame(&mut sock).await.unwrap().0, Action::Pong.as_u16());

    let hearing = tokio::spawn(async move { last_words(&mut sock).await.0 });
    let asked = Instant::now();
    server.shutdown().await;
    assert!(asked.elapsed() < Duration::from_secs(2), "took {:?}", asked.elapsed());
    assert_eq!(hearing.await.unwrap(), ErrorCode::ServerShuttingDown.as_u16());
}

/// Every publish is answered. A peer that sends first and reads later used to
/// be hung up on once 8192 answers waited for it, and what it had sent by then
/// was lost.
#[tokio::test(flavor = "multi_thread")]
async fn a_peer_that_reads_its_answers_late_gets_them_all() {
    const SENT: u64 = 300_000;
    let mut server = TestServerBuilder::new().write_buffer_cap(16).spawn().await;
    let (mut answers, mut requests) = raw_connection(&server.addr).await.into_split();
    let sending = tokio::spawn(async move {
        let pings = frame(Action::Ping, 1, b"").repeat(SENT as usize);
        requests.write_all(&pings).await.map(|()| requests)
    });
    tokio::time::sleep(Duration::from_millis(300)).await;
    let mut all = vec![0; SENT as usize * HEADER_SIZE];
    let read = tokio::time::timeout(Duration::from_secs(10), answers.read_exact(&mut all)).await;
    assert!(matches!(read, Ok(Ok(_))), "hung up on: {read:?}");
    sending.await.unwrap().expect("everything was taken");
    server.shutdown().await;
}

/// The drain gives up on a subscriber that does not read. If that is all that
/// happens, a client that was only slow waits for ever: nothing tells it that
/// its subscription is gone.
#[tokio::test(flavor = "multi_thread")]
async fn a_subscriber_given_up_on_is_hung_up_on() {
    let mut server = TestServerBuilder::new()
        .write_buffer_cap(16)
        .max_feed_per_cycle(1)
        .drain_stall_evict_ms(200)
        .spawn()
        .await;
    let client = server.connect().await;
    let stream = StreamBuilder::new(b"slow").filter(b"slow.>").create(&client).await.unwrap();
    let consumer_id = ConsumerBuilder::new(b"c")
        .ack_policy(AckPolicy::None)
        .deliver_mode(DeliverMode::Fanout)
        .create(&client, stream)
        .await
        .unwrap();

    let mut slow = raw_connection(&server.addr).await;
    let subscribe = Subscribe {
        consumer_id,
        subscription_id: 1,
        filters: Vec::new(),
    };
    slow.write_all(&subscribe.encode(1)).await.unwrap();
    read_frame(&mut slow).await.expect("subscribed");
    let payload = Bytes::from(vec![0; 1 << 20]);
    for _ in 0..64 {
        client.publish_wait(stream, b"slow.a", payload.clone()).await.unwrap();
    }
    tokio::time::sleep(Duration::from_secs(1)).await;

    let mut buf = vec![0; 1 << 20];
    let reading = async { while matches!(slow.read(&mut buf).await, Ok(n) if n > 0) {} };
    let ended = tokio::time::timeout(Duration::from_secs(5), reading).await;
    assert!(ended.is_ok(), "the connection of a dead subscription is still open");
    server.shutdown().await;
}
