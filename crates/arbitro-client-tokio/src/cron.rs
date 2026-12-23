//! Cron scheduling — `client.cron("name").every("...").run(handler)`.
//!
//! A `CronBuilder` registers a cron job on the broker and binds a local
//! async callback. When the broker fires the job, the client dispatches
//! to the registered handler and sends a `CronAck` on completion.
//!
//! Multiple clients can register the same cron name — the broker picks
//! one per fire (queue semantics). On reconnect, the client
//! re-registers all active crons automatically.

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};

use bytes::Bytes;

use arbitro_proto::error::ProtoError;
use arbitro_proto::v2::header::HEADER_SIZE;
use arbitro_proto::wire::cron::{
    decode_cron_fire, encode_create_cron, encode_cron_ack, encode_delete_cron, CreateCronBody,
};

use crate::client::Client;
use crate::error::ClientError;
use crate::state::{Held, Inner};

// ── CronContext ─────────────────────────────────────────────────────────────

/// Context passed to the cron handler callback on each fire.
#[derive(Debug, Clone)]
pub struct CronContext {
    /// Cron job name.
    pub name: String,
    /// UTC timestamp (ms since epoch) when the broker intended this fire.
    pub fire_time_ms: u64,
    /// Monotonic fire counter (1-based).
    pub fire_count: u64,
}

// ── Handler type ────────────────────────────────────────────────────────────

/// Type-erased async cron handler.
pub(crate) type CronHandler =
    Arc<dyn Fn(CronContext) -> Pin<Box<dyn Future<Output = ()> + Send>> + Send + Sync>;

// ── CronState ───────────────────────────────────────────────────────────────

/// Shared state for all active cron registrations on this client.
pub struct CronState {
    handlers: Mutex<HashMap<Bytes, CronEntry>>,
}

impl std::fmt::Debug for CronState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CronState").finish()
    }
}

struct CronEntry {
    handler: CronHandler,
    config: CreateCronBody,
    /// Seq of the request that created it. While that one is unanswered its
    /// own frame is on the way, and a reconnect must not send a second one.
    opened_by: u64,
}

impl CronState {
    pub(crate) fn new() -> Self {
        Self {
            handlers: Mutex::new(HashMap::new()),
        }
    }

    fn insert(&self, name: Bytes, entry: CronEntry) -> Option<CronEntry> {
        self.handlers.lock().unwrap().insert(name, entry)
    }

    /// Remove a cron handler.
    fn remove(&self, name: &[u8]) {
        self.handlers.lock().unwrap().remove(name);
    }

    /// Look up a handler by name (returns a clone of the Arc).
    fn get_handler(&self, name: &[u8]) -> Option<CronHandler> {
        self.handlers
            .lock()
            .unwrap()
            .get(name)
            .map(|e| e.handler.clone())
    }
}

/// A cron the broker has not confirmed yet. Dropped before that — refused,
/// timed out, cancelled — it puts back whatever the name had before.
struct Unconfirmed<'a> {
    state: &'a CronState,
    name: Bytes,
    before: Option<CronEntry>,
    confirmed: bool,
}

impl Drop for Unconfirmed<'_> {
    fn drop(&mut self) {
        if self.confirmed {
            return;
        }
        match self.before.take() {
            Some(entry) => drop(self.state.insert(self.name.clone(), entry)),
            None => self.state.remove(&self.name),
        }
    }
}

// ── CronBuilder ─────────────────────────────────────────────────────────────

/// Fluent builder for cron job registration.
///
/// ```rust,no_run
/// # use arbitro_client_tokio::Client;
/// # async fn example(client: &Client) {
/// let cron = client.cron(b"billing")
///     .every(b"0 0 1 * *")
///     .tz(b"America/New_York")
///     .run(|ctx| async move {
///         println!("fire #{}", ctx.fire_count);
///     })
///     .await
///     .unwrap();
///
/// // Later:
/// cron.stop().await.unwrap();
/// # }
/// ```
#[derive(Debug)]
pub struct CronBuilder<'a> {
    client: &'a Client,
    name: Bytes,
    every: Option<String>,
    tz: Option<String>,
    timeout_ms: u32,
    overlap: bool,
}

impl Client {
    /// Start building a cron job, see [`CronBuilder`].
    pub fn cron<'a>(&'a self, name: &[u8]) -> CronBuilder<'a> {
        CronBuilder::new(self, name)
    }
}

impl<'a> CronBuilder<'a> {
    fn new(client: &'a Client, name: &[u8]) -> Self {
        Self {
            client,
            name: Bytes::copy_from_slice(name),
            every: None,
            tz: None,
            timeout_ms: 30_000, // 30s default
            overlap: false,
        }
    }

    /// Set the cron expression (required).
    pub fn every(mut self, expr: &[u8]) -> Self {
        self.every = Some(String::from_utf8_lossy(expr).to_string());
        self
    }

    /// Set the timezone (optional, defaults to UTC).
    pub fn tz(mut self, timezone: &[u8]) -> Self {
        self.tz = Some(String::from_utf8_lossy(timezone).to_string());
        self
    }

    /// Set handler timeout in milliseconds (default: 30000).
    pub fn timeout_ms(mut self, ms: u32) -> Self {
        self.timeout_ms = ms;
        self
    }

    /// Allow overlapping fires (default: false).
    pub fn overlap(mut self, allow: bool) -> Self {
        self.overlap = allow;
        self
    }

    /// Register the cron and bind the handler. Returns a handle to control
    /// the cron lifecycle.
    ///
    /// Each fire runs the handler in a task of its own.
    pub async fn run<F, Fut>(self, handler: F) -> Result<CronHandle, ClientError>
    where
        F: Fn(CronContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        let refuse = |what: &str| ClientError::InvalidConfig(format!("cron: {what}"));
        let config = CreateCronBody {
            // The name travels as JSON one way and as bytes the other; a
            // repaired one would never find its handler again.
            name: std::str::from_utf8(&self.name)
                .map_err(|_| refuse("the name is not UTF-8"))?
                .to_string(),
            every: self
                .every
                .ok_or_else(|| refuse("`every` is required before `run`"))?,
            tz: self.tz,
            timeout_ms: self.timeout_ms,
            overlap: self.overlap,
        };

        let inner = &self.client.inner;
        let seq = inner.seq_alloc.next();
        let frame = encode_create_cron(seq, &config);
        let entry = CronEntry {
            handler: Arc::new(move |ctx| Box::pin(handler(ctx))),
            config,
            opened_by: seq,
        };
        // Bound first: the first fire can outrun the reply.
        let mut opening = Unconfirmed {
            state: &inner.cron_state,
            before: inner.cron_state.insert(self.name.clone(), entry),
            name: self.name.clone(),
            confirmed: false,
        };
        inner.request(seq, frame).await?;
        opening.confirmed = true;
        drop(opening);

        Ok(CronHandle {
            inner: Arc::clone(inner),
            name: self.name,
        })
    }
}

// ── CronHandle ──────────────────────────────────────────────────────────────

/// Handle to a registered cron job. Use `.stop()` to unregister.
#[derive(Debug)]
pub struct CronHandle {
    inner: Arc<Held>,
    name: Bytes,
}

impl CronHandle {
    /// Unregister this cron job from the broker, for every worker sharing its
    /// name, and remove the local handler. Stopping one that is already gone
    /// is not an error.
    ///
    /// After any other error the job is still registered: call it again.
    pub async fn stop(&self) -> Result<(), ClientError> {
        let seq = self.inner.seq_alloc.next();
        let frame = encode_delete_cron(seq, &self.name);
        self.inner.request(seq, frame).await?;
        self.inner.cron_state.remove(&self.name);
        Ok(())
    }
}

// ── Dispatch (called from reader.rs) ────────────────────────────────────────

/// Start the handler of a fired cron; its `CronAck` leaves when it ends.
pub(crate) fn on_cron_fire(frame: &Bytes, inner: &Arc<Inner>) -> Result<(), ClientError> {
    let view = decode_cron_fire(&frame[HEADER_SIZE..])
        .ok_or(ClientError::Proto(ProtoError::InvalidLength))?;
    let name = frame.slice_ref(view.name);
    let Some(handler) = inner.cron_state.get_handler(&name) else {
        return send_cron_ack(inner, &name, false);
    };
    let ctx = CronContext {
        name: String::from_utf8_lossy(&name).into_owned(),
        fire_time_ms: view.fire_time_ms,
        fire_count: view.fire_count,
    };
    let inner = Arc::clone(inner);
    tokio::spawn(async move {
        // In a task of its own, so a panic is an answer too.
        let ok = tokio::spawn(async move { handler(ctx).await }).await.is_ok();
        // Only a closed client refuses it, and the broker forgot the fire
        // together with the connection.
        let _ = send_cron_ack(&inner, &name, ok);
    });
    Ok(())
}

fn send_cron_ack(inner: &Inner, name: &[u8], ok: bool) -> Result<(), ClientError> {
    let seq = inner.seq_alloc.next();
    inner.send_control(encode_cron_ack(seq, name, ok))
}

// ── Reconnect replay ───────────────────────────────────────────────────────

/// The frames that register every confirmed cron on a new connection.
pub(crate) fn replay_frames(inner: &Inner) -> Vec<Bytes> {
    let handlers = inner.cron_state.handlers.lock().unwrap();
    handlers
        .values()
        .filter(|e| !inner.pending.awaits(e.opened_by))
        .map(|e| encode_create_cron(inner.seq_alloc.next(), &e.config))
        .collect()
}
