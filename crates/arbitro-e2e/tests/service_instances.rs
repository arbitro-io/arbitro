//! Services with more than one instance, and with handlers that misbehave.

mod test_helper;

use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::sync::Arc;
use std::time::{Duration, Instant};

use arbitro_client_tokio::{
    decode_reply_to, AckPolicy, Client, ClientConfig, ConsumerBuilder, DeliverMode, Service,
    StreamBuilder,
};
use bytes::Bytes;
use test_helper::{eventually, in_another_process, TestServer, TestServerBuilder};

const BUDGET_MS: u64 = 5_000;

async fn echo(client: &Client, name: &str) -> Service {
    let service = client.service(name).build().await.unwrap();
    service.handle(b"echo", |req| async move { Ok(req.data().to_vec()) });
    service
}

/// Its own words come back. Another's are a wrong answer.
async fn hears_itself(caller: &Service, me: &'static str) {
    let heard = caller.request("mirror", b"both", Bytes::from(me), 4 * BUDGET_MS).await;
    assert_eq!(&heard.unwrap()[..], me.as_bytes());
}

fn counted(calls: &Arc<AtomicUsize>) -> impl Fn() -> usize {
    let calls = Arc::clone(calls);
    move || calls.load(SeqCst)
}

#[tokio::test(flavor = "multi_thread")]
async fn replies_reach_the_process_that_asked() {
    if let Ok(addr) = std::env::var("ASK_AT") {
        let client = Client::connect(ClientConfig { addr, ..Default::default() }).await.unwrap();
        let caller = client.service("caller").build().await.unwrap();
        return hears_itself(&caller, "child").await;
    }
    let mut server = TestServerBuilder::new().spawn().await;
    let client = server.connect().await;
    // The first service of its process, as in the other one.
    let caller = client.service("caller").build().await.unwrap();
    let mirror = client.service("mirror").build().await.unwrap();
    // Neither is answered before both have asked.
    let both = Arc::new(tokio::sync::Barrier::new(2));
    mirror.handle(b"both", move |req| {
        let both = Arc::clone(&both);
        async move {
            both.wait().await;
            Ok(req.data().to_vec())
        }
    });
    let vars = [("ASK_AT", server.addr.as_str())];
    let child = in_another_process("replies_reach_the_process_that_asked", &vars);
    tokio::join!(child, hears_itself(&caller, "parent"));
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn instances_that_come_and_go_leave_nothing_behind() {
    let mut server = TestServerBuilder::new().spawn().await;
    let client = server.connect().await;
    let mut consumers = Vec::new();
    for _ in 0..4 {
        let service = echo(&client, "mirror").await;
        let heard = service.request("mirror", b"echo", Bytes::from_static(b"x"), BUDGET_MS).await;
        assert_eq!(&heard.unwrap()[..], b"x");
        service.close();
        let listed = client.list_consumers(service.stream_id(), 0, 0).await.unwrap();
        consumers.push(TestServer::consumer_count(&listed));
    }
    assert!(consumers.iter().all(|n| *n == consumers[0]), "consumers: {consumers:?}");
    server.shutdown().await;
}

/// An echo service as clients up to 0.3 opened it: two consumers for each
/// instance. Tells how many requests it handled.
async fn old_instance(client: &Client, name: &str, number: u32) -> Arc<AtomicUsize> {
    let stream = StreamBuilder::new(format!("_svc-{name}").as_bytes())
        .filter(format!("_svc.{name}.>").as_bytes())
        .max_age_secs(3600)
        .create(client)
        .await
        .unwrap();
    let group = format!("_svc-{name}-worker");
    let (worker, methods) = (format!("{group}-{number}"), format!("_svc.{name}.m.>"));
    let worker = ConsumerBuilder::new(worker.as_bytes())
        .group(group.as_bytes())
        .filter(methods.as_bytes())
        .max_inflight(1024)
        .ack_policy(AckPolicy::Explicit)
        .ack_wait_ms(30_000)
        .create(client, stream)
        .await
        .unwrap();
    let mut requests = client.subscribe(stream, worker, methods.as_bytes()).await.unwrap();
    let replies = format!("_svc.{name}._r.{number}.>");
    ConsumerBuilder::new(format!("_svc-{name}-reply-{number}").as_bytes())
        .filter(replies.as_bytes())
        .ack_policy(AckPolicy::Explicit)
        .deliver_mode(DeliverMode::Fanout)
        .create(client, stream)
        .await
        .unwrap();
    let handled = Arc::new(AtomicUsize::new(0));
    let count = Arc::clone(&handled);
    let client = client.clone();
    tokio::spawn(async move {
        while let Some(request) = requests.recv().await {
            let (stream, to) = decode_reply_to(request.reply_to_raw()).unwrap();
            client.publish(stream, to, request.payload()).unwrap();
            count.fetch_add(1, SeqCst);
            request.ack();
        }
    });
    handled
}

/// Whoever upgrades does not have to stop everything first.
#[tokio::test(flavor = "multi_thread")]
async fn old_and_new_instances_share_a_service() {
    let mut server = TestServerBuilder::new().spawn().await;
    let client = server.connect().await;
    let caller = client.service("caller").build().await.unwrap();
    let ask = async |i: u8| {
        let heard = caller.request("mirror", b"echo", Bytes::from(vec![i]), BUDGET_MS).await;
        assert_eq!(heard.unwrap()[..], [i]);
    };
    let before = old_instance(&client, "mirror", 1).await;
    for i in 0..10 {
        ask(i).await;
    }
    let new = client.service("mirror").build().await.expect("next to an old one");
    let after = old_instance(&client, "mirror", 2).await;
    let here = Arc::new(AtomicUsize::new(0));
    let handled = Arc::clone(&here);
    new.handle(b"echo", move |request| {
        handled.fetch_add(1, SeqCst);
        async move { Ok(request.data().to_vec()) }
    });
    for i in 10..40 {
        ask(i).await;
    }
    // One that came before its handler is called again after 250 ms.
    tokio::time::sleep(Duration::from_millis(400)).await;
    let each = [&before, &after, &here].map(|n| n.load(SeqCst));
    assert_eq!(each.iter().sum::<usize>(), 40, "handled twice: {each:?}");
    assert!(each.iter().all(|n| *n > 0), "one of them got nothing: {each:?}");
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_method_is_not_the_start_of_another() {
    let mut server = TestServerBuilder::new().spawn().await;
    let client = server.connect().await;
    let service = client.service("store").build().await.unwrap();
    service.handle(b"get", |_| async { Ok(b"one".to_vec()) });
    service.handle(b"get_all", |_| async { Ok(b"all".to_vec()) });
    service.handle(b"get.old", |_| async { Ok(b"old".to_vec()) });
    let ask = |method: &'static [u8]| service.request("store", method, Bytes::new(), BUDGET_MS);
    assert_eq!(&ask(b"get_all").await.unwrap()[..], b"all");
    assert_eq!(&ask(b"get.old").await.unwrap()[..], b"old");
    assert_eq!(&ask(b"get.new").await.unwrap()[..], b"one", "whoever has `get` has what is below");
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stopped_handler_is_not_called() {
    let mut server = TestServerBuilder::new().spawn().await;
    let client = server.connect().await;
    let service = client.service("store").build().await.unwrap();
    let old = service.handle(b"get", |_| async { Ok(b"old".to_vec()) });
    let ask = || service.request("store", b"get", Bytes::new(), BUDGET_MS);
    assert_eq!(&ask().await.unwrap()[..], b"old");
    old.stop();
    service.handle(b"get", |_| async { Ok(b"new".to_vec()) });
    assert_eq!(&ask().await.unwrap()[..], b"new");
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_handler_that_panics_is_called_again() {
    let mut server = TestServerBuilder::new().spawn().await;
    let client = server.connect().await;
    let service = client.service("shaky").build().await.unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = counted(&calls);
    service.handle(b"work", move |_| {
        let call = calls.fetch_add(1, SeqCst);
        async move {
            assert!(call > 0, "the first call fails");
            Ok(b"done".to_vec())
        }
    });
    let heard = service.request("shaky", b"work", Bytes::new(), BUDGET_MS).await;
    assert_eq!(&heard.unwrap()[..], b"done");
    assert_eq!(seen(), 2);
    server.shutdown().await;
}

/// What nobody can handle now goes round between the broker and the service.
#[tokio::test(flavor = "multi_thread")]
async fn what_is_given_back_does_not_come_at_once() {
    let mut server = TestServerBuilder::new().spawn().await;
    let client = server.connect().await;
    let service = client.service("picky").build().await.unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = counted(&calls);
    service.handle(b"fails", move |_| {
        calls.fetch_add(1, SeqCst);
        async { Err("never".into()) }
    });
    service.send("picky", b"fails", Bytes::new()).await.unwrap();
    service.send("picky", b"unknown", Bytes::new()).await.unwrap();
    eventually("called twice", || seen() >= 2).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    let deliveries = client.metrics_snapshot().deliveries_received;
    assert!(deliveries < 20, "{deliveries} deliveries of two messages");
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn closing_ends_the_requests_that_wait() {
    let mut server = TestServerBuilder::new().spawn().await;
    let client = server.connect().await;
    let _silent = client.service("silent").build().await.unwrap();
    let caller = Arc::new(client.service("caller").build().await.unwrap());
    let asking = Arc::clone(&caller);
    let asked = tokio::spawn(async move {
        asking.request("silent", b"anything", Bytes::new(), BUDGET_MS).await
    });
    tokio::time::sleep(Duration::from_millis(200)).await;
    let since = Instant::now();
    caller.close();
    assert!(asked.await.unwrap().is_err());
    assert!(caller.request("silent", b"anything", Bytes::new(), BUDGET_MS).await.is_err());
    assert!(since.elapsed() < Duration::from_secs(2), "waited {:?}", since.elapsed());
    server.shutdown().await;
}

/// The reply is a message, and comes behind those that nobody reads.
#[tokio::test(flavor = "multi_thread")]
async fn a_request_is_answered_with_half_the_limit_unread() {
    let mut server = TestServerBuilder::new().spawn().await;
    let other = server.connect().await;
    let slow = other.service("slow").build().await.unwrap();
    slow.handle(b"work", |_| async {
        tokio::time::sleep(Duration::from_millis(500)).await;
        Ok(b"done".to_vec())
    });
    let stream = StreamBuilder::new(b"half").filter(b"half.>").create(&other).await.unwrap();
    for _ in 0..400 {
        other.publish_wait(stream, b"half.a", Bytes::from(vec![7; 8 << 10])).await.unwrap();
    }
    let config = ClientConfig { max_buffered_bytes: 4 << 20, ..Default::default() };
    let client = server.connect_with_config(config).await;
    let caller = client.service("caller").build().await.unwrap();
    let consumer = ConsumerBuilder::new(b"half").ack_policy(AckPolicy::None);
    let consumer = consumer.create(&client, stream).await.unwrap();
    let asked = caller.request("slow", b"work", Bytes::new(), BUDGET_MS);
    let (heard, _unread) = tokio::join!(asked, client.subscribe(stream, consumer, b""));
    assert_eq!(&heard.unwrap()[..], b"done");
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_request_that_runs_when_the_service_closes_is_answered() {
    let mut server = TestServerBuilder::new().spawn().await;
    let client = server.connect().await;
    let caller = client.service("caller").build().await.unwrap();
    let slow = client.service("slow").build().await.unwrap();
    slow.handle(b"work", |_| async {
        tokio::time::sleep(Duration::from_millis(300)).await;
        Ok(b"done".to_vec())
    });
    let close = async {
        tokio::time::sleep(Duration::from_millis(100)).await;
        slow.close();
        slow.stopped().await;
    };
    let asked = caller.request("slow", b"work", Bytes::new(), BUDGET_MS);
    let (heard, ()) = tokio::join!(asked, close);
    assert_eq!(&heard.unwrap()[..], b"done");
    server.shutdown().await;
}
