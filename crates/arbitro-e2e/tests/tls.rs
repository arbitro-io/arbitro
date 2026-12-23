//! A client and a broker that speak TLS, both ends as they ship.
#![cfg(feature = "tls")]

mod test_helper;
use test_helper::{TestServer, TestServerBuilder};

use arbitro_client_tokio::config::TlsConfig;
use arbitro_client_tokio::{Client, ClientConfig, ClientError, ReconnectPolicy};
use bytes::Bytes;

/// A broker for `localhost` with a certificate of its own, and that
/// certificate.
async fn broker() -> (TestServer, String, tempfile::TempDir) {
    let made = rcgen::generate_simple_self_signed(vec!["localhost".to_string()]).unwrap();
    let (cert, key) = (made.cert.pem(), made.key_pair.serialize_pem());
    let dir = tempfile::tempdir().unwrap();
    let paths = [("cert.pem", &cert), ("key.pem", &key)].map(|(name, pem)| {
        let path = dir.path().join(name);
        std::fs::write(&path, pem).unwrap();
        path.to_str().unwrap().to_string()
    });
    let server = TestServerBuilder::new().tls(&paths[0], &paths[1]).spawn().await;
    (server, cert, dir)
}

async fn connect(server: &TestServer, tls: TlsConfig) -> Result<Client, ClientError> {
    let once = ReconnectPolicy { max_attempts: Some(0), ..Default::default() };
    let addr = server.addr.clone();
    Client::connect(ClientConfig { addr, reconnect: once, tls: Some(tls), ..Default::default() })
        .await
}

async fn assert_works(client: Client) {
    let resp = client.create_stream(b"s", b"s.>", 0, 0, 0, 1, 0, 0, 0, 0).await.unwrap();
    let stream = TestServer::parse_id(&resp);
    // More than one TLS record.
    let payload = Bytes::from(vec![7u8; 100_000]);
    client.publish_wait(stream, b"s.a", payload).await.unwrap();
}

#[tokio::test]
async fn a_client_that_checks_nothing_gets_in() {
    let (server, _, _dir) = broker().await;
    let server_name = "whatever".to_string();
    let tls = TlsConfig { server_name, danger_accept_invalid_certs: true, ..Default::default() };
    assert_works(connect(&server, tls).await.unwrap()).await;
}

#[tokio::test]
async fn a_client_trusts_the_certificate_it_is_given_and_no_other() {
    let (server, cert, _dir) = broker().await;
    let (_, other, _) = broker().await;
    let trusting = |name: &str, pem: Option<&str>| TlsConfig {
        server_name: name.to_string(),
        root_ca_pem: pem.map(|pem| pem.as_bytes().to_vec()),
        ..Default::default()
    };
    assert_works(connect(&server, trusting("localhost", Some(&cert))).await.unwrap()).await;
    for (name, pem) in [
        ("localhost", None),
        ("localhost", Some(other.as_str())),
        ("another.host", Some(cert.as_str())),
        ("localhost", Some("no certificate")),
    ] {
        let refused = connect(&server, trusting(name, pem)).await;
        assert!(matches!(refused, Err(ClientError::Tls(_))), "{name} {pem:?}");
    }
}
