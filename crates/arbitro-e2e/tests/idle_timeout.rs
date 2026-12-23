//! idle_timeout tests.
//!
//! The server's keepalive sweep (`keepalive_loop` in
//! `arbitro-server/src/server.rs`) runs every `keepalive_interval` and
//! evicts any connection whose last activity is older than `idle_timeout`.
//! Eviction drops the connection's write sender, which closes the socket
//! on the client side.

mod test_helper;
use test_helper::{TestServer, TestServerBuilder};

use arbitro_client_tokio::{ClientConfig, ReconnectPolicy};
use arbitro_proto::v2::header::HEADER_SIZE;
use arbitro_proto::v2::ingress::hello::{HelloFrame, Role};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use zerocopy::IntoBytes;

const IDLE_TIMEOUT: Duration = Duration::from_secs(2);
// Sweep frequently relative to idle_timeout so eviction happens close to
// the deadline instead of lagging a full extra interval behind it.
const KEEPALIVE_INTERVAL: Duration = Duration::from_millis(300);

/// Client config with auto-reconnect disabled, so a server-initiated
/// disconnect is observable as an error on the next request rather than
/// being silently healed by a background reconnect.
fn no_reconnect_config(addr: &str) -> ClientConfig {
    ClientConfig {
        addr: addr.to_string(),
        reconnect: ReconnectPolicy {
            max_attempts: Some(0),
            ..Default::default()
        },
        ..ClientConfig::default()
    }
}

/// A peer that leaves the broker's Pings unanswered is gone for all the broker
/// knows. The client library answers them, so this one is a bare socket.
#[tokio::test(flavor = "multi_thread")]
async fn a_peer_that_answers_no_ping_is_disconnected() {
    let mut server = TestServerBuilder::new()
        .idle_timeout(IDLE_TIMEOUT)
        .keepalive_interval(KEEPALIVE_INTERVAL)
        .spawn()
        .await;
    let mut silent = tokio::net::TcpStream::connect(&server.addr).await.unwrap();
    let hello = HelloFrame::new(Role::Client);
    silent.write_all(hello.as_bytes()).await.unwrap();

    let connected = tokio::time::Instant::now();
    let mut pings = 0;
    let hung_up = async {
        let mut frame = [0u8; HEADER_SIZE];
        while silent.read_exact(&mut frame).await.is_ok() {
            pings += 1;
        }
    };
    tokio::time::timeout(IDLE_TIMEOUT + Duration::from_secs(2), hung_up)
        .await
        .expect("still connected long after the idle timeout");
    assert!(connected.elapsed() >= IDLE_TIMEOUT, "evicted before its time");
    assert!(pings > 0, "evicted without being asked");

    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn active_client_survives_past_idle_timeout_with_steady_traffic() {
    let mut server = TestServerBuilder::new()
        .idle_timeout(IDLE_TIMEOUT)
        .keepalive_interval(KEEPALIVE_INTERVAL)
        .spawn()
        .await;

    let client = server
        .connect_with_config(no_reconnect_config(&server.addr))
        .await;

    client
        .create_stream(b"steady", b"steady.>", 0, 0, 0, 1, 0, 0, 0, 0)
        .await
        .unwrap();

    // Send a request every 400ms for longer than 2x idle_timeout. If the
    // idle sweep were incorrectly evicting active connections, one of
    // these would fail.
    let rounds = 12; // 12 * 400ms = 4.8s, > 2x IDLE_TIMEOUT
    for i in 0..rounds {
        tokio::time::sleep(Duration::from_millis(400)).await;
        client.list_streams(0, 10).await.unwrap_or_else(|e| {
            panic!("round {i} failed, active client was wrongly evicted: {e:?}")
        });
    }

    let resp = client.list_streams(0, 1000).await.unwrap();
    assert_eq!(TestServer::stream_count(&resp), 1);

    server.shutdown().await;
}
