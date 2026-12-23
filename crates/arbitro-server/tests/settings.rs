//! The broker as an operator starts it: the real binary and its environment.
//!
//! What is set wrong has to stop the start. A broker that goes on without the
//! setting is up, but keeps, checks or logs less than its operator believes.

use std::io::{BufRead, BufReader, Read};
use std::path::Path;
use std::process::{Child, Command, Stdio};

struct Broker {
    process: Child,
    log: BufReader<std::process::ChildStdout>,
    /// Everything it said so far.
    said: String,
    up: bool,
}

impl Broker {
    fn start(dir: &Path, settings: &[(&str, &str)]) -> Self {
        let mut process = Command::new(env!("CARGO_BIN_EXE_arbitro-server"))
            .env_clear()
            .env("ARBITRO_LISTEN", "127.0.0.1:0")
            .env("ARBITRO_DATA_DIR", dir)
            .envs(settings.iter().copied())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let log = BufReader::new(process.stdout.take().unwrap());
        let mut broker = Broker { process, log, said: String::new(), up: false };
        broker.up = broker.says("broker state ready");
        broker
    }

    /// Wait for a line with `what`. `false`: it ended without.
    fn says(&mut self, what: &str) -> bool {
        loop {
            let from = self.said.len();
            if self.log.read_line(&mut self.said).unwrap() == 0 {
                return false;
            }
            if self.said[from..].contains(what) {
                return true;
            }
        }
    }

    /// Whether it was up, and all it said.
    fn end(mut self) -> (bool, String) {
        self.process.kill().unwrap();
        self.log.read_to_string(&mut self.said).unwrap();
        self.process.stderr.take().unwrap().read_to_string(&mut self.said).unwrap();
        (self.up, std::mem::take(&mut self.said))
    }
}

/// A test that fails leaves no broker behind.
impl Drop for Broker {
    fn drop(&mut self) {
        let _ = self.process.kill();
        let _ = self.process.wait();
    }
}

fn try_with(settings: &[(&str, &str)]) -> (bool, String) {
    let dir = tempfile::tempdir().unwrap();
    Broker::start(dir.path(), settings).end()
}

#[test]
fn a_setting_that_is_wrong_stops_the_start() {
    let wrong = [
        ("ARBITRO_FSYNC_POLICY", "evry"),
        ("ARBITRO_MAX_FRAME_SIZE", "64MB"),
        ("ARBITRO_SHARDS", "0"),
        ("ARBITRO_IDLE_TIMEOUT", "5m"),
        ("ARBITRO_AUTH_USERS", "alice"),
        ("ARBITRO_AUTH_USERS", "alice:tok:publsh"),
        ("ARBITRO_AUTH_USERS", "alice:tok"),
        ("ARBITRO_CLUSTER_PEERS", "1@127.0.0.1:9900,2-127.0.0.1:9901"),
        ("ARBITRO_LOG_FORMAT", "jsn"),
        ("ARBITRO_LOG", "arbitro_server=loud"),
        #[cfg(not(feature = "tls"))]
        ("ARBITRO_TLS_CERT", "cert.pem"),
        #[cfg(not(feature = "cluster"))]
        ("ARBITRO_CLUSTER_PEERS", "1@127.0.0.1:9900"),
    ];
    for (name, value) in wrong {
        let (up, said) = try_with(&[(name, value)]);
        assert!(!up, "{name}={value}: it went on:\n{said}");
        assert!(said.contains(name), "{name}={value}: it does not say what is wrong:\n{said}");
    }
}

#[test]
fn every_wrong_setting_is_named_and_no_secret_is() {
    let (up, said) = try_with(&[
        ("ARBITRO_SHARDS", "many"),
        ("ARBITRO_IDLE_TIMEOUT", "5m"),
        ("ARBITRO_AUTH_USERS", "s3cret"),
    ]);
    assert!(!up);
    for name in ["ARBITRO_SHARDS", "ARBITRO_IDLE_TIMEOUT", "ARBITRO_AUTH_USERS"] {
        assert!(said.contains(name), "{name} is missing:\n{said}");
    }
    assert!(!said.contains("s3cret"), "{said}");
}

/// `NAME=` is how a compose file says that something is not set.
#[test]
fn an_empty_setting_is_not_set() {
    let empty = [
        "ARBITRO_SHARDS",
        "ARBITRO_TLS_CERT",
        "ARBITRO_TLS_KEY",
        "ARBITRO_FSYNC_POLICY",
        "ARBITRO_CLUSTER_PEERS",
        "ARBITRO_AUTH_USERS",
        "ARBITRO_LOG",
    ];
    let (up, said) = try_with(&empty.map(|name| (name, "")));
    assert!(up, "{said}");
}

/// The number of CPUs is the default, and the machine may be another one now.
#[test]
fn the_shards_of_the_data_are_the_ones_it_was_written_with() {
    let dir = tempfile::tempdir().unwrap();
    let cpus = std::thread::available_parallelism().unwrap().get();
    let shards = (cpus + 1).to_string();
    assert!(Broker::start(dir.path(), &[("ARBITRO_SHARDS", &shards)]).end().0);
    let (up, said) = Broker::start(dir.path(), &[]).end();
    assert!(up, "{said}");
    let (up, said) = Broker::start(dir.path(), &[("ARBITRO_SHARDS", "1")]).end();
    assert!(!up, "asked for another number, it has to refuse:\n{said}");
}

/// The image holds the broker and nothing else: no shell, no curl.
#[test]
fn the_binary_can_ask_a_broker_whether_it_is_alive() {
    // Below the range the system gives to everybody else.
    let port = 30_000 + std::process::id() % 2_000;
    let settings = [("ARBITRO_HEALTH_LISTEN", &*format!("127.0.0.1:{port}"))];
    let alive = || {
        let mut check = Command::new(env!("CARGO_BIN_EXE_arbitro-server"));
        let check = check.arg("--healthcheck").env_clear().envs(settings);
        check.stderr(Stdio::null()).status().unwrap().success()
    };
    assert!(!alive(), "there is no broker");

    let dir = tempfile::tempdir().unwrap();
    let broker = Broker::start(dir.path(), &settings);
    let from = std::time::Instant::now();
    while !alive() {
        assert!(from.elapsed().as_secs() < 5, "it is up, and the check does not see it");
    }
    broker.end();
    assert!(!alive(), "the broker is gone");
}

#[test]
fn the_log_filter_counts_from_the_start() {
    let (up, said) = try_with(&[("ARBITRO_LOG", "info,arbitro_server::server=off")]);
    assert!(up);
    assert!(!said.contains("listening addr"), "{said}");
}

/// The environment of a process does not change, so its filter is not in it.
#[cfg(unix)]
#[test]
fn a_hangup_turns_the_details_on_and_off() {
    let dir = tempfile::tempdir().unwrap();
    let mut broker = Broker::start(dir.path(), &[("ARBITRO_LOG", "info")]);
    for filter in ["info,arbitro_server=debug", "info"] {
        let id = broker.process.id().to_string();
        assert!(Command::new("kill").args(["-HUP", &id]).status().unwrap().success());
        assert!(broker.says("log filter changed"), "{}", broker.said);
        let line = broker.said.lines().last().unwrap();
        assert!(line.trim_end().ends_with(&format!("filter={filter}")), "{line}");
    }
    broker.end();
}
