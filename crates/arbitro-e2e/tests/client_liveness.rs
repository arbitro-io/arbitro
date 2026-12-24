//! What a client must keep doing while one of its subscriptions is stuck, and
//! what must survive a cut connection.

mod test_helper;
use test_helper::{free_addr, TestServer, TestServerBuilder};

use std::collections::HashSet;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;
use std::time::Duration;

use arbitro_client_tokio::client::BatchEntry;
use arbitro_client_tokio::{Client, ClientConfig, ClientError, KeepAlive, ReconnectPolicy};
use arbitro_proto::config::{AckPolicy, DeliverMode, DeliverPolicy};
use bytes::Bytes;
use tokio::net::{TcpListener, TcpStream};
use tokio::time::timeout;
use tokio_util::sync::CancellationToken;

/// Several times the client's per-subscription queue, socket buffers included.
const BACKLOG: u32 = 60_000;

async fn create_stream(c: &Client, name: &[u8], filter: &[u8]) -> u32 {
    let r = c.create_stream(name, filter, 0, 0, 0, 1, 0, 0, 0, 0).await;
    TestServer::parse_id(&r.expect("create_stream"))
}

async fn create_consumer(c: &Client, stream_id: u32, name: &[u8], ack: AckPolicy) -> u32 {
    let r = c
        .create_consumer(
            stream_id,
            name,
            name,
            b"",
            0,
            ack as u8,
            DeliverPolicy::All as u8,
            DeliverMode::Queue as u8,
            0,
            0,
        )
        .await;
    TestServer::parse_id(&r.expect("create_consumer"))
}

async fn fill(c: &Client, stream_id: u32, subject: &[u8], count: u32) {
    let payload = Bytes::from_static(&[7u8; 64]);
    for start in (0..count).step_by(256) {
        let n = 256.min(count - start);
        let entries: Vec<_> = (0..n).map(|_| BatchEntry::new(subject, payload.clone())).collect();
        c.publish_batch_wait(stream_id, &entries).await.expect("fill");
    }
}

/// A TCP relay whose live connections can be cut, so the client has to redial
/// a broker that kept its state.
struct Relay {
    addr: String,
    cut: Arc<std::sync::Mutex<CancellationToken>>,
}

impl Relay {
    async fn to(upstream: &str) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let cut = Arc::new(std::sync::Mutex::new(CancellationToken::new()));
        let (upstream, live) = (upstream.to_string(), Arc::clone(&cut));
        tokio::spawn(async move {
            while let Ok((mut down, _)) = listener.accept().await {
                let (upstream, token) = (upstream.clone(), live.lock().unwrap().clone());
                tokio::spawn(async move {
                    let mut up = TcpStream::connect(&upstream).await.unwrap();
                    tokio::select! {
                        _ = token.cancelled() => {}
                        _ = tokio::io::copy_bidirectional(&mut down, &mut up) => {}
                    }
                });
            }
        });
        Self { addr, cut }
    }

    fn cut(&self) {
        std::mem::take(&mut *self.cut.lock().unwrap()).cancel();
    }
}

fn fast_reconnect(addr: &str) -> ClientConfig {
    ClientConfig {
        addr: addr.to_string(),
        reconnect: ReconnectPolicy {
            base: Duration::from_millis(10),
            cap: Duration::from_millis(50),
            max_attempts: None,
        },
        ..ClientConfig::default()
    }
}

async fn wait_live(c: &Client) {
    for _ in 0..500 {
        if c.list_streams(0, 1).await.is_ok() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("the client never came back");
}

// ── a stuck subscription ────────────────────────────────────────────────────

/// The first subscription holds a backlog nobody reads. The second one's reply
/// arrives behind it on the same connection.
#[tokio::test(flavor = "multi_thread")]
async fn subscribing_works_while_another_subscription_is_not_read() {
    let server = TestServerBuilder::new().spawn().await;
    let c = server.connect().await;
    let stream = create_stream(&c, b"unread", b"unread.>").await;
    fill(&c, stream, b"unread.a", BACKLOG).await;
    let first = create_consumer(&c, stream, b"first", AckPolicy::None).await;
    let second = create_consumer(&c, stream, b"second", AckPolicy::None).await;

    let mut unread = c.subscribe(stream, first, b"").await.expect("first");
    tokio::time::sleep(Duration::from_millis(300)).await;

    let mut sub = timeout(Duration::from_secs(5), c.subscribe(stream, second, b""))
        .await
        .expect("the reply is stuck behind the unread backlog")
        .expect("second");
    for i in 0..BACKLOG {
        let m = timeout(Duration::from_secs(10), sub.recv()).await;
        assert!(matches!(m, Ok(Some(_))), "second stopped at {i}");
    }
    for i in 0..BACKLOG {
        let m = timeout(Duration::from_secs(10), unread.recv()).await;
        assert!(matches!(m, Ok(Some(_))), "first lost its backlog at {i}");
    }
}

/// `orders` must not wait for whoever is slow with `logs`.
#[tokio::test(flavor = "multi_thread")]
async fn a_slow_subscription_does_not_starve_its_sibling() {
    let server = TestServerBuilder::new().spawn().await;
    let c = server.connect().await;
    let logs = create_stream(&c, b"logs", b"logs.>").await;
    let orders = create_stream(&c, b"orders", b"orders.>").await;
    let slow = create_consumer(&c, logs, b"slow", AckPolicy::None).await;
    let fast = create_consumer(&c, orders, b"fast", AckPolicy::Explicit).await;
    let _slow = c.subscribe(logs, slow, b"").await.expect("slow");
    let mut fast = c.subscribe(orders, fast, b"").await.expect("fast");

    let publisher = server.connect().await;
    fill(&publisher, logs, b"logs.a", BACKLOG).await;
    tokio::time::sleep(Duration::from_millis(300)).await;

    for i in 0..50u32 {
        let ok = timeout(
            Duration::from_secs(5),
            c.publish_wait(orders, b"orders.a", Bytes::copy_from_slice(&i.to_le_bytes())),
        );
        ok.await.expect("the publish reply is stuck behind logs").expect("publish");
        let m = timeout(Duration::from_secs(5), fast.recv()).await;
        m.expect("the order is stuck behind logs").expect("open").ack();
    }
}

/// A subscription nobody reads still pushes back on the broker instead of
/// growing without limit: what the client holds stays bounded.
#[tokio::test(flavor = "multi_thread")]
async fn an_unread_subscription_holds_a_bounded_backlog() {
    let server = TestServerBuilder::new().spawn().await;
    let publisher = server.connect().await;
    let stream = create_stream(&publisher, b"bounded", b"bounded.>").await;
    let consumer = create_consumer(&publisher, stream, b"bounded_c", AckPolicy::None).await;
    fill(&publisher, stream, b"bounded.a", BACKLOG).await;

    let c = server.connect().await;
    let mut sub = c.subscribe(stream, consumer, b"").await.expect("subscribe");
    tokio::time::sleep(Duration::from_millis(500)).await;
    let held = c.metrics().snapshot().deliveries_received;
    assert!(held < 2 * 4096, "an unread subscription buffered {held} messages");

    for i in 0..BACKLOG {
        let m = timeout(Duration::from_secs(10), sub.recv()).await;
        assert!(matches!(m, Ok(Some(_))), "stopped at {i}");
    }
}

/// What is held is over half the limit, where the client stops reading, and
/// under the limit, up to where it reads for a reply.
#[tokio::test(flavor = "multi_thread")]
async fn a_request_is_answered_with_half_the_limit_unread() {
    let server = TestServerBuilder::new().spawn().await;
    let config = ClientConfig { max_buffered_bytes: 4 << 20, ..ClientConfig::default() };
    let c = server.connect_with_config(config).await;
    let stream = create_stream(&c, b"half", b"half.>").await;
    let consumer = create_consumer(&c, stream, b"half_c", AckPolicy::None).await;
    let large = Bytes::from(vec![7u8; 8 << 10]);
    for _ in 0..400 {
        c.publish_wait(stream, b"half.a", large.clone()).await.expect("fill");
    }
    let _unread = c.subscribe(stream, consumer, b"").await.expect("subscribe");
    tokio::time::sleep(Duration::from_millis(300)).await;
    let asked = timeout(Duration::from_secs(5), c.list_streams(0, 1)).await;
    asked.expect("the reply is stuck behind the unread backlog").expect("list");
}

/// A cron handler is user code: while it runs, everything else must go on.
#[tokio::test(flavor = "multi_thread")]
async fn a_slow_cron_handler_does_not_block_the_connection() {
    let server = TestServerBuilder::new().spawn().await;
    let c = server.connect().await;
    let running = Arc::new(tokio::sync::Notify::new());
    let started = Arc::clone(&running);
    let _cron = c
        .cron(b"slow_cron")
        .every(b"* * * * * *")
        .run(move |_| {
            let started = Arc::clone(&started);
            async move {
                started.notify_one();
                tokio::time::sleep(Duration::from_secs(20)).await;
            }
        })
        .await
        .expect("cron");

    timeout(Duration::from_secs(5), running.notified()).await.expect("never fired");
    timeout(Duration::from_secs(3), c.list_streams(0, 10))
        .await
        .expect("a reply waited for the cron handler")
        .expect("list_streams");
}

// ── a cut connection ────────────────────────────────────────────────────────

/// More subscriptions than any internal queue is deep: every one has to be
/// open again after the cut, not only the first few.
#[tokio::test(flavor = "multi_thread")]
async fn every_subscription_survives_a_reconnect() {
    const SUBS: u32 = 200;
    let server = TestServerBuilder::new().spawn().await;
    let relay = Relay::to(&server.addr).await;
    let c = Client::connect(fast_reconnect(&relay.addr)).await.expect("connect");
    let stream = create_stream(&c, b"many", b"many.>").await;

    let mut subs = Vec::new();
    for i in 0..SUBS {
        let name = format!("many_{i}");
        let id = create_consumer(&c, stream, name.as_bytes(), AckPolicy::None).await;
        subs.push(c.subscribe(stream, id, b"").await.expect("subscribe"));
    }
    relay.cut();
    tokio::time::sleep(Duration::from_millis(100)).await;
    wait_live(&c).await;

    c.publish_wait(stream, b"many.a", Bytes::from_static(b"x")).await.expect("publish");
    let mut silent = 0;
    for sub in &mut subs {
        if !matches!(timeout(Duration::from_secs(1), sub.recv()).await, Ok(Some(_))) {
            silent += 1;
        }
        if silent > 3 {
            break;
        }
    }
    assert_eq!(silent, 0, "subscriptions that went silent after the reconnect");
}

/// One batch opens three; one is dropped. After a cut the broker must not be
/// told to open the dropped one again: it would deliver into the void.
#[tokio::test(flavor = "multi_thread")]
async fn a_dropped_batch_sibling_stays_dropped_after_a_reconnect() {
    const MSGS: u32 = 60;
    let server = TestServerBuilder::new().spawn().await;
    let relay = Relay::to(&server.addr).await;
    let c = Client::connect(fast_reconnect(&relay.addr)).await.expect("connect");
    let stream = create_stream(&c, b"sib", b"sib.>").await;
    let consumer = create_consumer(&c, stream, b"sib_c", AckPolicy::Explicit).await;
    let filters = vec![b"sib.>".to_vec(); 3];
    let mut out = c.subscribe_batch(stream, consumer, filters).await.expect("batch");
    assert_eq!(out.accepted.len(), 3);
    drop(out.accepted.pop());

    relay.cut();
    tokio::time::sleep(Duration::from_millis(100)).await;
    wait_live(&c).await;
    fill(&c, stream, b"sib.a", MSGS).await;

    let (mut a, mut b) = (out.accepted.remove(0), out.accepted.remove(0));
    let mut got = HashSet::new();
    while let Ok(Some(m)) = timeout(Duration::from_secs(1), async {
        tokio::select! { m = a.recv() => m, m = b.recv() => m }
    })
    .await
    {
        m.ack();
        got.insert(m.seq);
    }
    assert_eq!(got.len(), MSGS as usize, "the rest went to the dropped sibling");
}

/// One of the consumers was deleted while the client was away. Only the
/// subscription of that one is over.
#[tokio::test(flavor = "multi_thread")]
async fn only_the_subscription_that_is_refused_ends_after_a_reconnect() {
    let server = TestServerBuilder::new().spawn().await;
    let relay = Relay::to(&server.addr).await;
    let c = Client::connect(fast_reconnect(&relay.addr)).await.expect("connect");
    let stream = create_stream(&c, b"part", b"part.>").await;
    let stays = create_consumer(&c, stream, b"stays", AckPolicy::Explicit).await;
    let goes = create_consumer(&c, stream, b"goes", AckPolicy::Explicit).await;
    let mut open = c.subscribe(stream, stays, b"").await.expect("stays");
    let mut over = c.subscribe(stream, goes, b"").await.expect("goes");

    let other = server.connect().await;
    other.delete_consumer(goes).await.expect("delete");
    relay.cut();
    let end = timeout(Duration::from_secs(5), over.recv()).await;
    assert!(matches!(end, Ok(None)), "still waiting on a consumer that is gone");

    other.publish_wait(stream, b"part.a", Bytes::from_static(b"x")).await.expect("publish");
    let got = timeout(Duration::from_secs(5), open.recv()).await;
    assert!(matches!(got, Ok(Some(_))), "the other one ended with it");
}

/// The broker came back without the consumer. The subscription is over, and
/// its reader has to learn that instead of waiting forever.
#[tokio::test(flavor = "multi_thread")]
async fn a_subscription_the_broker_forgot_ends() {
    let addr = free_addr();
    let mut first = TestServerBuilder::new().spawn_on(&addr).await;
    let c = Client::connect(fast_reconnect(&addr)).await.expect("connect");
    let stream = create_stream(&c, b"forgot", b"forgot.>").await;
    let consumer = create_consumer(&c, stream, b"forgot_c", AckPolicy::Explicit).await;
    let mut sub = c.subscribe(stream, consumer, b"").await.expect("subscribe");

    first.shutdown().await;
    let _second = TestServerBuilder::new().spawn_on(&addr).await;
    let end = timeout(Duration::from_secs(10), sub.recv()).await;
    assert!(matches!(end, Ok(None)), "still waiting on a subscription that is gone");
}

// ── the end of a client ─────────────────────────────────────────────────────

#[tokio::test(flavor = "multi_thread")]
async fn recv_ends_when_the_client_closes() {
    let server = TestServerBuilder::new().spawn().await;
    let c = server.connect().await;
    let stream = create_stream(&c, b"closing", b"closing.>").await;
    let consumer = create_consumer(&c, stream, b"closing_c", AckPolicy::Explicit).await;
    let mut sub = c.subscribe(stream, consumer, b"").await.expect("subscribe");
    c.close();
    let end = timeout(Duration::from_secs(3), sub.recv()).await;
    assert!(matches!(end, Ok(None)), "recv() outlived close()");
}

#[tokio::test(flavor = "multi_thread")]
async fn recv_ends_when_the_client_stops_reconnecting() {
    let mut server = TestServerBuilder::new().spawn().await;
    let mut cfg = fast_reconnect(&server.addr);
    cfg.reconnect.max_attempts = Some(2);
    let c = Client::connect(cfg).await.expect("connect");
    let stream = create_stream(&c, b"gone", b"gone.>").await;
    let consumer = create_consumer(&c, stream, b"gone_c", AckPolicy::Explicit).await;
    let mut sub = c.subscribe(stream, consumer, b"").await.expect("subscribe");
    server.shutdown().await;
    let end = timeout(Duration::from_secs(10), sub.recv()).await;
    assert!(matches!(end, Ok(None)), "recv() waits on a connection nobody retries");
}

/// `publish()` said `Ok`, so `close()` may not throw the message away.
#[tokio::test(flavor = "multi_thread")]
async fn what_was_published_before_close_reaches_the_broker() {
    const MSGS: u32 = 3_000;
    let server = TestServerBuilder::new().spawn().await;
    let reader = server.connect().await;
    let stream = create_stream(&reader, b"last", b"last.>").await;
    let consumer = create_consumer(&reader, stream, b"last_c", AckPolicy::None).await;
    let mut sub = reader.subscribe(stream, consumer, b"").await.expect("subscribe");

    let c = server.connect().await;
    for _ in 0..MSGS {
        c.publish(stream, b"last.a", Bytes::from_static(b"x")).expect("publish");
    }
    c.close();
    for i in 0..MSGS {
        let m = timeout(Duration::from_secs(3), sub.recv()).await;
        assert!(matches!(m, Ok(Some(_))), "{i} of {MSGS} arrived");
    }
}

/// The same for an ack: losing it runs the handler a second time.
#[tokio::test(flavor = "multi_thread")]
async fn what_was_acked_before_close_is_not_delivered_again() {
    const MSGS: u32 = 200;
    let server = TestServerBuilder::new().spawn().await;
    let next = server.connect().await;
    let stream = create_stream(&next, b"handed", b"handed.>").await;
    let consumer = create_consumer(&next, stream, b"handed_c", AckPolicy::Explicit).await;
    fill(&next, stream, b"handed.a", MSGS).await;

    let c = server.connect().await;
    let mut sub = c.subscribe(stream, consumer, b"").await.expect("subscribe");
    for _ in 0..MSGS {
        sub.recv().await.expect("message").ack();
    }
    c.close();

    let mut again = next.subscribe(stream, consumer, b"").await.expect("subscribe");
    let m = timeout(Duration::from_secs(1), again.recv()).await;
    assert!(m.is_err(), "seq {} was acked and came back", m.unwrap().unwrap().seq);
}

/// Accepts one connection and tells when the peer has closed it.
async fn a_peer() -> (String, tokio::task::JoinHandle<()>) {
    use tokio::io::AsyncReadExt;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let hung_up = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        while matches!(socket.read(&mut [0u8; 1024]).await, Ok(n) if n > 0) {}
    });
    (addr, hung_up)
}

/// Nobody holds the client any more, so nobody can close it either.
#[tokio::test(flavor = "multi_thread")]
async fn an_abandoned_client_hangs_up() {
    let (addr, hung_up) = a_peer().await;
    let c = Client::connect(fast_reconnect(&addr)).await.expect("connect");
    drop(c.clone());
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!hung_up.is_finished(), "a clone took the connection with it");
    drop(c);
    let end = timeout(Duration::from_secs(3), hung_up).await;
    assert!(end.is_ok(), "the connection outlived its last owner");
}

/// Waiting quietly for messages is a use of the connection. The broker asks
/// with a Ping, and an answered one is not idle.
#[tokio::test(flavor = "multi_thread")]
async fn a_quiet_subscriber_is_not_evicted_as_idle() {
    let server = TestServerBuilder::new()
        .idle_timeout(Duration::from_millis(600))
        .keepalive_interval(Duration::from_millis(100))
        .spawn()
        .await;
    let mut cfg = fast_reconnect(&server.addr);
    cfg.reconnect.max_attempts = Some(0);
    let c = Client::connect(cfg).await.expect("connect");
    let stream = create_stream(&c, b"quiet", b"quiet.>").await;
    let consumer = create_consumer(&c, stream, b"quiet_c", AckPolicy::Explicit).await;
    let mut sub = c.subscribe(stream, consumer, b"").await.expect("subscribe");
    let m = timeout(Duration::from_millis(1_800), sub.recv()).await;
    assert!(m.is_err(), "the subscription ended while it waited");
    let r = timeout(Duration::from_secs(3), c.list_streams(0, 1)).await;
    assert!(matches!(r, Ok(Ok(_))), "evicted while it waited");
}

// ── crons ───────────────────────────────────────────────────────────────────

#[tokio::test(flavor = "multi_thread")]
async fn a_cron_says_what_is_wrong_with_it() {
    let server = TestServerBuilder::new().spawn().await;
    let c = server.connect().await;
    let r = c.cron(b"no_schedule").run(|_| async {}).await;
    assert!(matches!(r, Err(ClientError::InvalidConfig(_))), "got {r:?}");

    let cron = c.cron(b"fine").every(b"0 0 1 1 *").run(|_| async {}).await.expect("cron");
    cron.stop().await.expect("stop");
    cron.stop().await.expect("already stopped is stopped");
    c.close();
    assert!(cron.stop().await.is_err(), "nobody was told to stop it");
}

/// A schedule the broker refuses must not take the running one with it.
#[tokio::test(flavor = "multi_thread")]
async fn a_refused_cron_leaves_the_running_one_alone() {
    let server = TestServerBuilder::new().spawn().await;
    let c = server.connect().await;
    let fired = Arc::new(tokio::sync::Notify::new());
    let on_fire = Arc::clone(&fired);
    let every_second = move |_| {
        let on_fire = Arc::clone(&on_fire);
        async move { on_fire.notify_one() }
    };
    let _cron = c.cron(b"same").every(b"* * * * * *").run(every_second).await.expect("cron");
    let r = c.cron(b"same").every(b"not a schedule").run(|_| async {}).await;
    assert!(r.is_err(), "got {r:?}");
    fired.notified().await;
    timeout(Duration::from_secs(3), fired.notified()).await.expect("it stopped firing");
}

// ── requests ────────────────────────────────────────────────────────────────

/// A peer that accepts and never answers.
#[tokio::test(flavor = "multi_thread")]
async fn a_request_without_a_reply_times_out() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((s, _)) = listener.accept().await {
            held.push(s);
        }
    });
    let mut cfg = fast_reconnect(&addr);
    cfg.request_timeout = Duration::from_millis(300);
    cfg.keep_alive = KeepAlive {
        interval: Duration::from_secs(60),
        timeout: Duration::from_secs(120),
    };
    let c = Client::connect(cfg).await.expect("connect");
    let r = timeout(Duration::from_secs(5), c.list_streams(0, 1)).await;
    assert!(matches!(r, Ok(Err(ClientError::Timeout))), "got {r:?}");
    let r = timeout(Duration::from_secs(5), c.publish_wait(1, b"a", Bytes::new())).await;
    assert!(matches!(r, Ok(Err(ClientError::Timeout))), "got {r:?}");
}

/// 300 entries travel as two frames. The stream has room for the first only.
#[tokio::test(flavor = "multi_thread")]
async fn a_batch_reports_a_refusal_in_any_of_its_chunks() {
    const DISCARD_NEW: u8 = 1;
    let server = TestServerBuilder::new().spawn().await;
    let c = server.connect().await;
    let r = c.create_stream(b"tight", b"tight.>", 256, 0, 0, 1, 0, 0, DISCARD_NEW, 0).await;
    let stream = TestServer::parse_id(&r.expect("create_stream"));
    let entries: Vec<_> = (0..300)
        .map(|_| BatchEntry::new(b"tight.a", Bytes::from_static(b"x")))
        .collect();
    let r = c.publish_batch_wait(stream, &entries).await;
    assert!(r.is_err(), "44 refused messages were reported as stored");
}

/// More callers than the client has producer slots, all at the same instant.
#[tokio::test(flavor = "multi_thread")]
async fn many_simultaneous_requests_are_all_served() {
    let server = TestServerBuilder::new().spawn().await;
    let c = server.connect().await;
    let stream = create_stream(&c, b"busy", b"busy.>").await;
    let failed = Arc::new(AtomicU32::new(0));
    for _ in 0..50 {
        let mut js = tokio::task::JoinSet::new();
        for i in 0..64 {
            let (c, failed) = (c.clone(), Arc::clone(&failed));
            js.spawn(async move {
                let r = match i % 2 {
                    0 => c.list_streams(0, 1).await,
                    _ => c.publish_wait(stream, b"busy.a", Bytes::new()).await,
                };
                if r.is_err() {
                    failed.fetch_add(1, Ordering::Relaxed);
                }
            });
        }
        while js.join_next().await.is_some() {}
    }
    assert_eq!(failed.load(Ordering::Relaxed), 0, "requests refused before leaving");
}

/// A subject is a u16 length on the wire; a longer one used to be cut there,
/// and its tail read as payload.
#[tokio::test(flavor = "multi_thread")]
async fn an_oversized_subject_is_refused_locally() {
    let server = TestServerBuilder::new().spawn().await;
    let c = server.connect().await;
    let stream = create_stream(&c, b"long", b"long.>").await;
    let subject = vec![b'a'; u16::MAX as usize + 10];
    let r = c.publish(stream, &subject, Bytes::from_static(b"x"));
    assert!(matches!(r, Err(ClientError::InvalidConfig(_))), "got {r:?}");
    let r = c.publish_wait(stream, &subject, Bytes::from_static(b"x")).await;
    assert!(matches!(r, Err(ClientError::InvalidConfig(_))), "got {r:?}");
}

/// Counters an operator reads must move.
#[tokio::test(flavor = "multi_thread")]
async fn metrics_count_what_happened() {
    let server = TestServerBuilder::new().spawn().await;
    let relay = Relay::to(&server.addr).await;
    let c = Client::connect(fast_reconnect(&relay.addr)).await.expect("connect");
    let stream = create_stream(&c, b"count", b"count.>").await;
    let consumer = create_consumer(&c, stream, b"count_c", AckPolicy::Explicit).await;
    let mut sub = c.subscribe(stream, consumer, b"").await.expect("subscribe");
    fill(&c, stream, b"count.a", 2).await;
    sub.recv().await.expect("one").ack();
    sub.recv().await.expect("two").nack();
    tokio::time::sleep(Duration::from_millis(200)).await;
    let m = c.metrics().snapshot();
    assert_eq!((m.acks_sent, m.nacks_sent, m.active_subscriptions), (1, 1, 1));
    assert!(m.manage_requests_sent >= 2, "{m:?}");
    drop(sub);
    relay.cut();
    tokio::time::sleep(Duration::from_millis(100)).await;
    wait_live(&c).await;
    let m = c.metrics().snapshot();
    assert_eq!((m.reconnects, m.active_subscriptions), (1, 0));
}
