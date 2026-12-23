//! The real broker, in a process of its own.
#![allow(dead_code)]

use std::io::{BufRead, BufReader, Read};
use std::path::Path;
use std::process::{Child, Command, Stdio};

use arbitro_client_tokio::{Client, ClientConfig, ReconnectPolicy};

pub struct Broker {
    pub process: Child,
    log: BufReader<std::process::ChildStdout>,
    /// Everything it said so far.
    pub said: String,
    up: bool,
}

pub fn command(dir: &Path, settings: &[(&str, &str)]) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_arbitro-server"));
    command
        .env_clear()
        .env("ARBITRO_LISTEN", "127.0.0.1:0")
        .env("ARBITRO_DATA_DIR", dir)
        .envs(settings.iter().copied());
    command
}

impl Broker {
    pub fn start(dir: &Path, settings: &[(&str, &str)]) -> Self {
        Self::run(command(dir, settings))
    }

    pub fn run(mut command: Command) -> Self {
        let command = command.stdout(Stdio::piped()).stderr(Stdio::piped());
        let mut process = command.spawn().unwrap();
        let log = BufReader::new(process.stdout.take().unwrap());
        let mut broker = Broker { process, log, said: String::new(), up: false };
        broker.up = broker.says("broker state ready");
        broker
    }

    /// Wait for a line with `what`. `false`: it ended without.
    pub fn says(&mut self, what: &str) -> bool {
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

    /// What it said after the last `name=`.
    pub fn told(&self, name: &str) -> &str {
        let (_, value) = self.said.rsplit_once(&format!("{name}=")).expect(name);
        value.split_whitespace().next().unwrap()
    }

    /// A client that is gone when its broker is.
    pub async fn client(&self) -> Client {
        let reconnect = ReconnectPolicy { max_attempts: Some(0), ..Default::default() };
        let addr = self.told("listening addr").to_string();
        let config = ClientConfig { addr, reconnect, ..Default::default() };
        Client::connect(config).await.unwrap()
    }

    /// Killed. Whether it was up, and all it said.
    pub fn end(mut self) -> (bool, String) {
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
