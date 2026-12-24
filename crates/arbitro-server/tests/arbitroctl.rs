//! What `arbitroctl` is told to do, done by a real broker.

mod broker;

use arbitro_client_tokio::{AckPolicy, ConsumerBuilder, DeliverMode, StreamBuilder};
use tokio::process::Command;

struct Broker {
    broker: broker::Broker,
    _dir: tempfile::TempDir,
}

impl Broker {
    fn start() -> Self {
        let dir = tempfile::tempdir().unwrap();
        Broker { broker: broker::Broker::start(dir.path(), &[]), _dir: dir }
    }

    /// What it printed, or what it complained about.
    async fn ctl(&self, words: &str) -> Result<String, String> {
        let mut ctl = Command::new(env!("CARGO_BIN_EXE_arbitroctl"));
        ctl.args(words.split(' ')).env("ARBITRO_ADDR", self.broker.told("listening addr"));
        let done = ctl.output().await.unwrap();
        let text = |bytes| String::from_utf8(bytes).unwrap();
        match done.status.success() {
            true => Ok(text(done.stdout)),
            false => Err(text(done.stderr)),
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn every_command_does_what_it_says() {
    let broker = Broker::start();
    let said = broker.ctl("create-stream orders --max-msgs 10").await.unwrap();
    assert!(said.starts_with("created stream=orders id="), "{said}");
    broker.ctl("create-stream bills --filter invoice.*").await.unwrap();

    let client = broker.broker.client().await;
    let id = |reply: bytes::Bytes| u64::from_le_bytes(reply[..8].try_into().unwrap());
    let stream = id(client.get_stream(b"orders").await.unwrap()) as u32;
    let bills = id(client.get_stream(b"bills").await.unwrap()) as u32;
    client.publish_wait(bills, b"invoice.1", bytes::Bytes::new()).await.unwrap();
    let seq = id(client.publish_wait(stream, b"orders.new", bytes::Bytes::new()).await.unwrap());
    ConsumerBuilder::new(b"old")
        .group(b"g")
        .ack_policy(AckPolicy::Explicit)
        .max_inflight(1)
        .deliver_mode(DeliverMode::Fanout)
        .ack_wait_ms(1000)
        .create(&client, stream)
        .await
        .unwrap();

    let pending = broker.ctl("consumer-pending orders old").await.unwrap();
    assert!(pending.ends_with("ack_pending=0\n"), "{pending}");
    assert!(broker.ctl("list-consumers --stream orders").await.unwrap().contains("(1)"));
    broker.ctl("delete-consumer orders old").await.unwrap();
    assert!(broker.ctl("list-consumers").await.unwrap().contains("consumers (0)"));
    assert!(broker.ctl("delete-consumer orders old").await.is_err(), "it is gone");

    broker.ctl(&format!("delete-message orders {seq}")).await.unwrap();
    broker.ctl("drain-subject orders orders.new").await.unwrap();
    broker.ctl("purge-stream orders").await.unwrap();
    broker.ctl("delete-stream orders").await.unwrap();
    let left = broker.ctl("list-streams").await.unwrap();
    assert!(left.contains("streams (1)") && left.contains("bills"), "{left}");
}

#[tokio::test(flavor = "multi_thread")]
async fn it_sees_every_stream_there_is() {
    let broker = Broker::start();
    // One connection may create 1,000.
    for numbers in [0..1000, 1000..1005] {
        let client = broker.broker.client().await;
        for n in numbers {
            let (name, filter) = (format!("s{n}"), format!("s{n}.>"));
            let (name, filter) = (name.as_bytes(), filter.as_bytes());
            StreamBuilder::new(name).filter(filter).create(&client).await.unwrap();
        }
    }
    let listed = broker.ctl("list-streams").await.unwrap();
    assert!(listed.starts_with("streams (1005):"), "{}", &listed[..40]);
    for n in 1000..1005 {
        broker.ctl(&format!("list-consumers --stream s{n}")).await.unwrap();
    }
}

/// `--max-msgs 10k` made a stream without a limit.
#[tokio::test(flavor = "multi_thread")]
async fn what_it_does_not_understand_it_does_not_do() {
    let broker = Broker::start();
    for words in ["create-stream a --max-msgs 10k", "create-stream a --max 10", "delete-stream"] {
        broker.ctl(words).await.expect_err(words);
    }
    assert!(broker.ctl("list-streams").await.unwrap().contains("streams (0)"));
}
