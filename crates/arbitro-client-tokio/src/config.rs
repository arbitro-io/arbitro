//! Client configuration — connection target, limits, reconnect policy,
//! heartbeat.

use std::time::Duration;

use crate::error::ClientError;
use crate::transport::frame::{CONTROL_LEASES, MAX_WRITE_PRODUCERS, WRITE_QUEUE_CAP};

/// Top-level client configuration.
#[derive(Debug, Clone)]
pub struct ClientConfig {
    /// Broker address (`host:port`).
    pub addr: String,
    /// Reconnection backoff policy.
    pub reconnect: ReconnectPolicy,
    /// Heartbeat / dead-connection detection.
    pub keep_alive: KeepAlive,
    /// Depth of each publish producer's ring, in frames.
    ///
    /// Must be a non-zero power of two — the ring indexes with a mask.
    /// [`Client::connect`](crate::Client::connect) rejects anything else.
    ///
    /// The two long-lived control tasks (heartbeat and the sender) do not use
    /// this depth; they take
    /// [`CONTROL_QUEUE_CAP`](crate::transport::frame::CONTROL_QUEUE_CAP)
    /// instead, so raising this does not multiply their memory too.
    pub write_queue_capacity: usize,

    /// How many producers may hold a lease at once — one ring each.
    ///
    /// Two are reserved for the control tasks; the rest serve publishes, and
    /// a fire-and-forget one that finds none free gets
    /// [`ClientError::PoolExhausted`](crate::ClientError::PoolExhausted).
    /// Calls that await a reply never do.
    ///
    /// Rings are allocated on first claim rather than at connect, so an
    /// unclaimed producer slot costs a five-cache-line skeleton instead of
    /// `depth * ≈144 B`. Raising this is cheap; the memory that matters is
    /// what actually gets claimed.
    pub max_write_producers: usize,

    /// How long a publish that awaits a broker reply parks on a full ring
    /// before giving up with [`ClientError::QueueFull`](crate::ClientError::QueueFull).
    ///
    /// Same role as Kafka's `max.block.ms`: bounded, so a peer that has
    /// stopped draining surfaces as an error instead of an unbounded hang.
    /// Fire-and-forget publishes never park — they return `QueueFull` at once
    /// and the caller decides.
    pub max_block: Duration,

    /// How long a call that awaits a broker reply waits for it before giving
    /// up with [`ClientError::Timeout`](crate::ClientError::Timeout).
    ///
    /// The broker may still have executed the request: a timeout says the
    /// answer did not arrive, not that the work was not done.
    pub request_timeout: Duration,

    /// How long one attempt to reach the broker may take, TLS included,
    /// before it counts as failed with
    /// [`ClientError::Timeout`](crate::ClientError::Timeout).
    pub connect_timeout: Duration,

    /// Bytes of delivered messages that nobody has taken yet, about 150 more
    /// than the payload for each, before the client stops reading from the
    /// socket, which pushes back on the broker.
    ///
    /// It stops at half of it, or when every subscription has 4096 messages
    /// waiting, unless a reply is awaited. At the limit it stops all the same:
    /// a request then times out unless messages are taken meanwhile. So where a
    /// handler makes requests, give its consumer a `max_inflight` whose
    /// messages fit in here: without one all that is in the stream comes.
    pub max_buffered_bytes: usize,

    /// Durable redelivery-dedup store (WAL), including **where it lives**.
    ///
    /// `None` (the default) means no dedup store: a redelivered message runs
    /// the handler again, which is the plain at-least-once contract.
    ///
    /// `Some(cfg)` makes [`Client::connect`](crate::Client::connect) open a
    /// [`Wal`](crate::ackstore::wal::Wal) so a restarted process recognizes
    /// messages it already processed. The storage path is
    /// [`WalConfig::dir`](crate::ackstore::WalConfig::dir):
    ///
    /// ```ignore
    /// // explicit path — what a packaged service should do
    /// ClientConfig { ack_store: Some(WalConfig::new("/var/lib/myapp/ackstore")), ..d }
    ///
    /// // platform default path (ARBITRO_ACKSTORE_DIR, else the OS state dir)
    /// ClientConfig { ack_store: Some(WalConfig::default()), ..d }
    /// ```
    ///
    /// See [`WalConfig`](crate::ackstore::WalConfig) for the default-path rules
    /// and the one-writer-per-directory requirement.
    ///
    /// [`Client::connect_with_ackstore`](crate::Client::connect_with_ackstore)
    /// still takes precedence when a caller wants a fully custom
    /// [`Store`](crate::ackstore::Store) implementation.
    pub ack_store: Option<crate::ackstore::WalConfig>,
    /// Bearer token sent once per connection, right after the Hello frame.
    ///
    /// `None` (the default, or `ARBITRO_TOKEN` unset) sends no `Auth` frame at
    /// all, which is what a broker with authentication disabled expects.
    ///
    /// The token is re-sent on every reconnect — it travels in the handshake,
    /// so a reconnect cannot silently drop it. Authentication happens once per
    /// connection and is never re-checked per message; rotating a credential
    /// means reconnecting, not sending a second `Auth`.
    ///
    /// A wrong token is terminal: the broker replies `AuthFailed` and closes,
    /// and the client stops reconnecting instead of hammering the broker with
    /// a credential that will never work.
    ///
    /// Capped at 4096 bytes — the broker rejects anything larger (it expects a
    /// token, never a payload).
    pub auth_token: Option<String>,
    /// TLS configuration. `None` → plain TCP. Requires the `tls` feature.
    #[cfg(feature = "tls")]
    pub tls: Option<TlsConfig>,
}

/// Maximum accepted `auth_token` length. Mirrors the broker's `Auth` frame cap
/// (`MAX_AUTH_FRAME_BODY` in `arbitro-server`): a longer token is rejected at
/// the socket, so catching it locally turns a confusing disconnect into a
/// clear configuration error.
pub const MAX_AUTH_TOKEN_LEN: usize = 4096;

impl Default for ClientConfig {
    fn default() -> Self {
        Self {
            // The port a broker listens on by default.
            addr: "127.0.0.1:9898".to_string(),
            reconnect: ReconnectPolicy::default(),
            keep_alive: KeepAlive::default(),
            write_queue_capacity: WRITE_QUEUE_CAP,
            max_write_producers: 16,
            max_block: crate::publish::DEFAULT_MAX_BLOCK,
            request_timeout: Duration::from_secs(30),
            connect_timeout: Duration::from_secs(10),
            max_buffered_bytes: 64 * 1024 * 1024,
            ack_store: None,
            // Env fallback so a deployment can turn auth on without a code
            // change. An explicit field set by the caller overrides this,
            // because `Default` runs first and the caller assigns after.
            auth_token: std::env::var("ARBITRO_TOKEN").ok().filter(|t| !t.is_empty()),
            #[cfg(feature = "tls")]
            tls: None,
        }
    }
}

impl ClientConfig {
    /// What the broker or the write pool would choke on, before anything is
    /// opened.
    pub(crate) fn check(&self) -> Result<(), ClientError> {
        // The broker hangs up on a longer one with a code that does not say
        // why, and the client would dial again for ever.
        let token = self.auth_token.as_ref().map_or(0, String::len);
        if token > MAX_AUTH_TOKEN_LEN {
            return Err(ClientError::InvalidConfig(format!(
                "auth_token is {token} bytes, the broker accepts at most {MAX_AUTH_TOKEN_LEN}"
            )));
        }
        let depth = self.write_queue_capacity;
        if !depth.is_power_of_two() {
            return Err(ClientError::InvalidConfig(format!(
                "write_queue_capacity must be a non-zero power of two, got {depth}"
            )));
        }
        let producers = self.max_write_producers;
        if producers <= CONTROL_LEASES || producers > MAX_WRITE_PRODUCERS {
            return Err(ClientError::InvalidConfig(format!(
                "max_write_producers must be {}..={MAX_WRITE_PRODUCERS} ({CONTROL_LEASES} are \
                 reserved for background tasks), got {producers}",
                CONTROL_LEASES + 1,
            )));
        }
        Ok(())
    }
}

/// TLS configuration for the client connection.
///
/// When provided, the client wraps the underlying TCP stream with a
/// TLS layer using `tokio-rustls`. The server name is used for SNI
/// and certificate verification.
#[cfg(feature = "tls")]
#[derive(Debug, Clone, Default)]
pub struct TlsConfig {
    /// Server name for SNI + cert verification (e.g. "broker.example.com").
    pub server_name: String,
    /// PEM certificates to trust, and no others: your own CA, or the broker's
    /// self-signed certificate. `None` = the public CAs.
    pub root_ca_pem: Option<Vec<u8>>,
    /// Accept invalid/self-signed certs. **Dangerous** — only for dev.
    pub danger_accept_invalid_certs: bool,
}

/// Decorrelated-jitter backoff policy (AWS algorithm):
/// `next = min(cap, rand(base, prev * 3))`.
#[derive(Debug, Clone)]
pub struct ReconnectPolicy {
    /// Initial / minimum delay.
    pub base: Duration,
    /// Maximum single-attempt delay.
    pub cap: Duration,
    /// Total attempts before giving up. `None` = retry forever.
    pub max_attempts: Option<u32>,
}

impl Default for ReconnectPolicy {
    fn default() -> Self {
        Self {
            base: Duration::from_millis(100),
            cap: Duration::from_secs(30),
            max_attempts: None,
        }
    }
}

/// Heartbeat watchdog — detects dead connections faster than TCP keepalive.
#[derive(Debug, Clone)]
pub struct KeepAlive {
    /// Send a Ping when the connection is idle for this long.
    pub interval: Duration,
    /// Declare the connection dead if no Pong arrives within this budget.
    pub timeout: Duration,
}

impl Default for KeepAlive {
    fn default() -> Self {
        Self {
            interval: Duration::from_secs(30),
            timeout: Duration::from_secs(60),
        }
    }
}
