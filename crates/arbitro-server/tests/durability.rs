//! What a confirmed publish is worth, by `ARBITRO_FSYNC_POLICY`.

mod broker;
use broker::Broker;

use std::collections::HashSet;
use std::time::Duration;

use arbitro_client_tokio::client::BatchEntry;
use arbitro_client_tokio::Client;
use arbitro_proto::config::{AckPolicy, DeliverMode, DeliverPolicy};
use bytes::Bytes;

async fn stream(client: &Client) -> u32 {
    client.create_stream(b"k", b"k.>", 0, 0, 0, 1, 0, 0, 0, 0).await.unwrap();
    let id = client.get_stream(b"k").await.unwrap();
    u32::from_le_bytes(id[..4].try_into().unwrap())
}

/// Publishes until the broker is gone. What was confirmed.
async fn publish(client: Client, name: String, at_once: usize) -> Vec<String> {
    let stream = stream(&client).await;
    let mut confirmed = Vec::new();
    for round in 0.. {
        let ids: Vec<_> = (0..at_once).map(|n| format!("{name}-{round}-{n}")).collect();
        let entry = |id: &String| BatchEntry::new(b"k.a", Bytes::from(id.clone()));
        let entries: Vec<_> = ids.iter().map(entry).collect();
        let stored = match &entries[..] {
            [one] => client.publish_wait(stream, one.subject, one.payload.clone()).await,
            all => client.publish_batch_wait(stream, all).await,
        };
        match stored {
            Ok(_) => confirmed.extend(ids),
            Err(_) => break,
        }
    }
    confirmed
}

/// Everything the broker holds, in a set, each once.
async fn read_all(broker: &Broker) -> HashSet<String> {
    let client = broker.client().await;
    let stream = stream(&client).await;
    let (ack, from) = (AckPolicy::None as u8, DeliverPolicy::All as u8);
    let mode = DeliverMode::Fanout as u8;
    let made = client.create_consumer(stream, b"all", b"all", b"", 0, ack, from, mode, 0, 0).await;
    let consumer = u32::from_le_bytes(made.unwrap()[..4].try_into().unwrap());
    let mut sub = client.subscribe(stream, consumer, b"").await.unwrap();
    let mut held = HashSet::new();
    for _ in 0..broker.told("messages").parse::<usize>().unwrap() {
        let message = tokio::time::timeout(Duration::from_secs(10), sub.recv()).await;
        let id = String::from_utf8(message.unwrap().unwrap().data().to_vec()).unwrap();
        assert!(!held.contains(&id), "{id} is there twice");
        held.insert(id);
    }
    held
}

async fn killed_while_clients_publish(policy: &str) {
    let dir = tempfile::tempdir().unwrap();
    let settings = [("ARBITRO_FSYNC_POLICY", policy), ("ARBITRO_SHARDS", "2")];
    let mut confirmed = Vec::new();
    for round in 0..3 {
        let broker = Broker::start(dir.path(), &settings);
        let mut publishers = Vec::new();
        for (n, at_once) in [1, 1, 20, 20].into_iter().enumerate() {
            let client = broker.client().await;
            publishers.push(tokio::spawn(publish(client, format!("{round}-{n}"), at_once)));
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
        broker.end();
        for publisher in publishers {
            let of_one = publisher.await.unwrap();
            assert!(!of_one.is_empty(), "it was killed before anything was confirmed");
            confirmed.extend(of_one);
        }
    }
    let held = read_all(&Broker::start(dir.path(), &settings)).await;
    let lost = confirmed.iter().filter(|id| !held.contains(*id)).count();
    assert_eq!(lost, 0, "of {} confirmed", confirmed.len());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_kill_loses_nothing_that_was_confirmed() {
    killed_while_clients_publish("none").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn nor_does_it_with_a_sync_for_every_publish() {
    killed_while_clients_publish("every").await;
}

/// For the process that calls it: no write to a mapped file gets to the disk.
#[cfg(target_os = "linux")]
fn the_disk_refuses() -> std::io::Result<()> {
    use libc::*;
    let step = |code: u32, k: u32| sock_filter { code: code as u16, jt: 0, jf: 0, k };
    let mut steps = [
        step(BPF_LD | BPF_W | BPF_ABS, 0),
        sock_filter { jf: 1, ..step(BPF_JMP | BPF_JEQ | BPF_K, SYS_msync as u32) },
        step(BPF_RET | BPF_K, SECCOMP_RET_ERRNO | EIO as u32),
        step(BPF_RET | BPF_K, SECCOMP_RET_ALLOW),
    ];
    let program = sock_fprog { len: steps.len() as u16, filter: steps.as_mut_ptr() };
    let filtered = unsafe {
        prctl(PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0) == 0
            && prctl(PR_SET_SECCOMP, SECCOMP_MODE_FILTER, &program) == 0
    };
    filtered.then_some(()).ok_or_else(std::io::Error::last_os_error)
}

/// With `every` a refused sync is a refused publish. With `none` nobody waits
/// for the disk, so nobody hears of it.
#[cfg(target_os = "linux")]
#[tokio::test(flavor = "multi_thread")]
async fn what_the_disk_refused_is_not_confirmed() {
    use std::os::unix::process::CommandExt;
    for (policy, confirmed, left) in [("every", false, "0"), ("none", true, "3")] {
        let dir = tempfile::tempdir().unwrap();
        let settings = [("ARBITRO_FSYNC_POLICY", policy)];
        let mut command = broker::command(dir.path(), &settings);
        unsafe { command.pre_exec(the_disk_refuses) };
        let broker = Broker::run(command);
        let client = broker.client().await;
        let stream = stream(&client).await;
        let entry = || BatchEntry::new(b"k.a", Bytes::new());
        let one = client.publish_wait(stream, b"k.a", Bytes::new()).await;
        let batch = client.publish_batch_wait(stream, &[entry(), entry()]).await;
        assert_eq!((one.is_ok(), batch.is_ok()), (confirmed, confirmed), "{policy}");
        broker.end();
        let broker = Broker::start(dir.path(), &settings);
        assert_eq!(broker.told("messages"), left, "{policy}");
    }
}
