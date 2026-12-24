//! An ack that asks for an answer is told what it did, and nothing else.

mod test_helper;
use std::time::Duration;

use arbitro_client_tokio::{AckPolicy, Client, ConsumerBuilder, DeliverMode, StreamBuilder};
use arbitro_proto::action::Action;
use arbitro_proto::error::ErrorCode;
use arbitro_proto::v2::cold::{ColdBody, Subscribe};
use arbitro_proto::v2::egress::ack_state::AckBatchRespFrame;
use arbitro_proto::v2::header::flag;
use arbitro_proto::v2::ingress::ack_frame::{AckFrame, BatchAckFrame};
use arbitro_proto::v2::ingress::ack_state::AckBatchFrame;
use arbitro_proto::v2::ingress::hello::{HelloFrame, Role};
use bytes::Bytes;
use test_helper::{TestServer, TestServerBuilder};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use zerocopy::{FromBytes, IntoBytes};

const SUB: u32 = 7;

/// The stream `asked` and a consumer of it that has to ack.
async fn setup(client: &Client) -> (u32, u32) {
    let stream = StreamBuilder::new(b"asked").filter(b"asked.>").create(client).await.unwrap();
    let consumer = ConsumerBuilder::new(b"worker")
        .ack_policy(AckPolicy::Explicit)
        .deliver_mode(DeliverMode::Fanout)
        .create(client, stream)
        .await
        .unwrap();
    (stream, consumer)
}

/// The answer to `seq`, past what is delivered meanwhile.
async fn answer(sock: &mut TcpStream, seq: u64) -> (Option<Action>, Vec<u8>) {
    let read = async {
        loop {
            let mut frame = vec![0u8; 16];
            sock.read_exact(&mut frame).await.unwrap();
            let u32_at = |at: usize| u32::from_le_bytes(frame[at..at + 4].try_into().unwrap());
            let action = Action::from_u16(u16::from_le_bytes([frame[0], frame[1]]));
            let delivery = matches!(action, Some(Action::RepBatch | Action::FanoutBatch));
            let len = u32_at(if delivery { 8 } else { 4 }) as usize;
            let answers = u64::from_le_bytes(frame[8..16].try_into().unwrap());
            frame.resize(16 + len, 0);
            sock.read_exact(&mut frame[16..]).await.unwrap();
            if !delivery && action != Some(Action::Deliver) && answers == seq {
                return (action, frame);
            }
        }
    };
    tokio::time::timeout(Duration::from_secs(3), read).await.expect("no answer")
}

/// Sends `frame` with the wish for an answer, and gives the number in it.
async fn ask(sock: &mut TcpStream, seq: u64, mut frame: Vec<u8>) -> u64 {
    frame[2] |= flag::ACK_REQ;
    sock.write_all(&frame).await.unwrap();
    let (action, reply) = answer(sock, seq).await;
    assert_eq!(action, Some(Action::RepOk));
    u64::from_le_bytes(reply[16..24].try_into().unwrap())
}

/// A socket with one subscription, and `n` messages given to it.
async fn holding(server: &TestServer, client: &Client, n: u64) -> (TcpStream, u32) {
    let (stream, consumer) = setup(client).await;
    let mut sock = TcpStream::connect(&server.addr).await.unwrap();
    sock.write_all(HelloFrame::new(Role::Client).as_bytes()).await.unwrap();
    let subscribe = Subscribe { consumer_id: consumer, subscription_id: SUB, filters: vec![] };
    sock.write_all(&subscribe.encode(1)).await.unwrap();
    answer(&mut sock, 1).await;
    for _ in 0..n {
        client.publish_wait(stream, b"asked.x", Bytes::from_static(b"x")).await.unwrap();
    }
    for _ in 0..100 {
        if client.get_pending(consumer).await.unwrap() == n {
            return (sock, consumer);
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("not all were given");
}

#[tokio::test]
async fn a_batch_counts_only_what_was_in_flight() {
    let mut server = TestServerBuilder::new().spawn().await;
    let client = server.connect().await;
    let (mut sock, consumer) = holding(&server, &client, 1).await;
    let mut frame = vec![0u8; AckBatchFrame::wire_size(2)];
    AckBatchFrame::encode_into(&mut frame, 2, consumer, 0, 0, &[1, 99]);
    sock.write_all(&frame).await.unwrap();
    let (_, reply) = answer(&mut sock, 2).await;
    let reply = AckBatchRespFrame::ref_from_bytes(&reply).unwrap();
    assert_eq!(reply.body.accepted.get(), 1, "99 was never given to anybody");
    server.shutdown().await;
}

#[tokio::test]
async fn an_ack_that_asks_is_answered() {
    let mut server = TestServerBuilder::new().spawn().await;
    let client = server.connect().await;
    let (mut sock, consumer) = holding(&server, &client, 3).await;
    let one = |seq, acked, sub| AckFrame::new(seq, consumer, acked, sub).as_bytes().to_vec();
    assert_eq!(ask(&mut sock, 2, one(2, 1, SUB)).await, 1);
    assert_eq!(ask(&mut sock, 3, one(3, 1, SUB)).await, 0, "it was acked before");
    assert_eq!(ask(&mut sock, 4, one(4, 2, SUB + 1)).await, 0, "not a subscription of this socket");

    let mut many = vec![0u8; BatchAckFrame::wire_size(3)];
    BatchAckFrame::encode_into(&mut many, 5, consumer, &[(2, SUB), (3, SUB), (99, SUB)]);
    assert_eq!(ask(&mut sock, 5, many).await, 2);
    assert_eq!(client.get_pending(consumer).await.unwrap(), 0);

    let mut nobody = AckFrame::new(6, 4242, 1, SUB).as_bytes().to_vec();
    nobody[2] |= flag::ACK_REQ;
    sock.write_all(&nobody).await.unwrap();
    let (action, reply) = answer(&mut sock, 6).await;
    assert_eq!(action, Some(Action::RepError));
    let code = u16::from_le_bytes([reply[24], reply[25]]);
    assert_eq!(code, ErrorCode::ConsumerNotFound.as_u16());
    server.shutdown().await;
}

#[tokio::test]
async fn ack_sync_says_whether_the_broker_took_it() {
    let mut server = TestServerBuilder::new().spawn().await;
    let client = server.connect().await;
    let (stream, consumer) = setup(&client).await;
    let mut sub = client.subscribe(stream, consumer, b"").await.unwrap();
    let mut sibling = client.subscribe(stream, consumer, b"").await.unwrap();
    client.publish_wait(stream, b"asked.x", Bytes::from_static(b"x")).await.unwrap();

    let (msg, copy) = (sub.recv().await.unwrap(), sibling.recv().await.unwrap());
    assert!(msg.ack_sync().await.unwrap());
    assert!(!msg.ack_sync().await.unwrap(), "it was acked before");
    assert_eq!(client.get_pending(consumer).await.unwrap(), 1, "the sibling still has its own");
    assert!(copy.ack_sync().await.unwrap());
    assert_eq!(client.get_pending(consumer).await.unwrap(), 0);

    client.close();
    assert!(copy.ack_sync().await.is_err(), "nobody is there to answer");
    server.shutdown().await;
}
