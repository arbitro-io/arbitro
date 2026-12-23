//! Crons against a live broker: who gets a fire, when, and until when.

mod test_helper;
use test_helper::{free_addr, TestServer, TestServerBuilder};

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use arbitro_client_tokio::cron::{CronBuilder, CronContext, CronHandle};
use arbitro_client_tokio::{Client, ClientConfig, ClientError, ReconnectPolicy};
use arbitro_proto::error::ErrorCode;
use tokio::sync::mpsc::{unbounded_channel, UnboundedReceiver, UnboundedSender};
use tokio::time::timeout;

const EVERY_SECOND: &[u8] = b"* * * * * *";

type Fires = UnboundedReceiver<CronContext>;

/// Run `cron` with a handler that reports each fire and ends at once.
async fn report(cron: CronBuilder<'_>, to: UnboundedSender<CronContext>) -> CronHandle {
    let handler = move |fire| {
        to.send(fire).unwrap();
        async {}
    };
    cron.run(handler).await.expect("create cron")
}

/// The same with a handler that never ends.
async fn report_and_hang(cron: CronBuilder<'_>) -> (Fires, CronHandle) {
    let (to, fires) = unbounded_channel();
    let handler = move |fire| {
        to.send(fire).unwrap();
        std::future::pending()
    };
    (fires, cron.run(handler).await.expect("create cron"))
}

async fn next(fires: &mut Fires) -> CronContext {
    timeout(Duration::from_secs(10), fires.recv()).await.expect("no fire").unwrap()
}

async fn broker() -> (TestServer, Client) {
    let server = TestServerBuilder::new().spawn().await;
    let client = server.connect().await;
    (server, client)
}

#[tokio::test(flavor = "multi_thread")]
async fn each_fire_goes_to_one_of_the_workers() {
    let server = TestServerBuilder::new().spawn().await;
    let (to, mut fires) = unbounded_channel();
    let mut workers = Vec::new();
    for _ in 0..10 {
        let client = server.connect().await;
        let cron = client.cron(b"shared").every(EVERY_SECOND);
        let handle = report(cron, to.clone()).await;
        workers.push((client, handle));
    }
    // Were it sent to all of them, a count would come more than once.
    for count in 1..=3 {
        let fire = next(&mut fires).await;
        assert_eq!((fire.name.as_str(), fire.fire_count), ("shared", count));
    }
    for (_, handle) in &workers {
        handle.stop().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cron_goes_on_after_the_broker_restarts() {
    let addr = free_addr();
    let mut server = TestServerBuilder::new().spawn_on(&addr).await;
    let reconnect = ReconnectPolicy {
        base: Duration::from_millis(100),
        cap: Duration::from_millis(500),
        max_attempts: Some(30),
    };
    let client =
        server.connect_with_config(ClientConfig { reconnect, ..ClientConfig::default() }).await;
    let (to, mut fires) = unbounded_channel();
    let _cron = report(client.cron(b"restarted").every(EVERY_SECOND), to).await;
    next(&mut fires).await;

    server.shutdown().await;
    while fires.try_recv().is_ok() {}
    let _server = TestServerBuilder::new().spawn_on(&addr).await;
    assert_eq!(next(&mut fires).await.fire_count, 1, "the new broker counts from the start");
}

/// `tz` was stored and listed, and the schedule was read as UTC.
#[tokio::test(flavor = "multi_thread")]
async fn a_cron_follows_the_clock_of_its_zone() {
    let (_server, client) = broker().await;
    let hours = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs() / 3600;
    // Five hours ahead of UTC all year; the next hour too, should this one end.
    let every = format!("* * {},{} * * *", (hours + 5) % 24, (hours + 6) % 24);
    let (to, mut fires) = unbounded_channel();
    let cron = client.cron(b"abroad").every(every.as_bytes()).tz(b"Etc/GMT-5");
    let _cron = report(cron, to).await;
    next(&mut fires).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_schedule_nobody_can_follow_is_refused() {
    let (_server, client) = broker().await;
    for (every, tz) in [("* * * * * *", "Mars/Olympus"), ("never", "UTC"), ("61 * * * *", "UTC")] {
        let cron = client.cron(b"odd").every(every.as_bytes()).tz(tz.as_bytes());
        let answer = cron.run(|_| async {}).await;
        let refused = matches!(answer, Err(ClientError::Broker { code: ErrorCode::InvalidSchedule }));
        assert!(refused, "{every} in {tz}: {answer:?}");
    }
}

/// It was let go after one interval, while the handler was still at work.
#[tokio::test(flavor = "multi_thread")]
async fn a_fire_waits_until_the_one_before_it_ended() {
    let (_server, client) = broker().await;
    let (mut fires, _cron) = report_and_hang(client.cron(b"alone").every(EVERY_SECOND)).await;
    next(&mut fires).await;
    let second = timeout(Duration::from_millis(2200), fires.recv()).await;
    assert!(second.is_err(), "two handlers at once");
}

#[tokio::test(flavor = "multi_thread")]
async fn fires_overlap_when_they_may_and_a_late_handler_is_given_up() {
    let (_server, client) = broker().await;
    let overlapping = client.cron(b"crowd").every(EVERY_SECOND).overlap(true);
    let late = client.cron(b"late").every(EVERY_SECOND).timeout_ms(1000);
    let ((mut crowd, _one), (mut again, _two)) =
        tokio::join!(report_and_hang(overlapping), report_and_hang(late));
    for fires in [&mut crowd, &mut again] {
        next(fires).await;
        assert_eq!(next(fires).await.fire_count, 2);
    }
}

/// The default limit is 1000 for one connection.
#[tokio::test(flavor = "multi_thread")]
async fn a_cron_that_was_stopped_does_not_count() {
    let (_server, client) = broker().await;
    for i in 0..1001 {
        let cron = client.cron(b"again").every(b"0 0 1 1 *").run(|_| async {}).await;
        let cron = cron.unwrap_or_else(|e| panic!("cron {i}: {e}"));
        cron.stop().await.unwrap();
    }
}
