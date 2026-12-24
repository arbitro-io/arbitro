//! One connection, from its HELLO to its last frame.

use std::convert::Infallible;
use std::future::Future;
use std::pin::pin;
use std::sync::Arc;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use tokio::io::AsyncReadExt;
use tokio::sync::{mpsc, watch};
use tokio::task::JoinSet;
use tokio::time::{Instant, Interval, MissedTickBehavior};
use zerocopy::{FromBytes, IntoBytes};

use arbitro_engine_v2::types::ConnectionId;
use arbitro_proto::action::Action;
use arbitro_proto::error::ErrorCode;
use arbitro_proto::v2::egress::rep_frame::RepErrFrame;
use arbitro_proto::v2::header::{Header, HEADER_SIZE};
use arbitro_proto::v2::ingress::hello::{HelloFrame, HELLO_FRAME_SIZE};

use crate::auth::{AuthOutcome, Authenticator, Credentials};
use crate::common::Session;
use crate::config::Config;
use crate::cron::CronRegistry;
use crate::shard::ShardRouter;
use crate::transport::dispatch::{dispatch, Scratch};
use crate::transport::socket::{ConnReader, ConnWriter};
use crate::transport::ConnectionRegistry;

/// ROB-1: for HELLO and Auth. Nobody holds a connection by saying nothing.
const HANDSHAKE_DEADLINE: Duration = Duration::from_secs(10);
/// SEC-1: an Auth frame holds a token. It is read before anyone is trusted.
const MAX_AUTH_BODY: usize = 4096;
const READ_BUFFER: usize = 64 * 1024;
/// `max_ops_per_sec` counts from the first frame of each window.
const RATE_WINDOW: Duration = Duration::from_secs(1);
/// An interval of 0 turns the keepalive off.
const NEVER: Duration = Duration::from_secs(365 * 24 * 60 * 60);

/// What the connections of the broker work with.
pub(crate) struct Service {
    pub router: ShardRouter,
    pub registry: ConnectionRegistry,
    pub crons: Arc<CronRegistry>,
    pub authenticator: Arc<Authenticator>,
    /// `None`: the broker is on its own.
    #[cfg(feature = "cluster")]
    pub cluster: Option<Arc<crate::cluster::agreement::Agreement>>,
    pub limits: Limits,
}

pub(crate) struct Limits {
    max_frame_size: usize,
    max_ops_per_sec: u32,
    idle_timeout: Duration,
    keepalive_interval: Duration,
    /// What a peer that was hung up on has to hang up as well.
    linger: Duration,
}

impl Limits {
    pub fn new(config: &Config) -> Self {
        let interval = config.keepalive_interval;
        Self {
            max_frame_size: config.max_frame_size,
            max_ops_per_sec: config.max_ops_per_sec,
            idle_timeout: config.idle_timeout,
            keepalive_interval: if interval.is_zero() { NEVER } else { interval },
            linger: config.shutdown_timeout,
        }
    }
}

/// Why a connection is over.
enum End {
    /// Nothing to say, or nobody to say it to.
    Closed,
    /// What the peer did wrong, and the seq of the frame it did it in.
    Refused(ErrorCode, u64),
    /// The whole broker stops.
    Stopping,
}

impl End {
    fn last_words(&self) -> Option<RepErrFrame> {
        match *self {
            End::Closed => None,
            End::Refused(code, seq) => Some(RepErrFrame::new(seq, seq, code.as_u16())),
            End::Stopping => Some(RepErrFrame::new(0, 0, ErrorCode::ServerShuttingDown.as_u16())),
        }
    }
}

/// Serve a connection until it is hung up on. `busy` is held for as long as it
/// may still ask something of the shards.
pub(super) async fn serve(
    (reader, writer): (ConnReader, ConnWriter),
    service: Arc<Service>,
    stop: watch::Receiver<bool>,
    busy: mpsc::Sender<()>,
) {
    let (session, writing) = service.registry.register(writer);
    let hang_up = session.close_on_drop();
    let (mut reader, end) = {
        let mut connection = Connection::new(reader, &session, &service, stop);
        let Err(end) = connection.run().await;
        (connection.reader, end)
    };
    if let Some(error) = end.last_words() {
        session.send(Bytes::copy_from_slice(error.as_bytes()));
    }
    drop(hang_up);
    // The shards of a broker that stops put down where everybody was.
    if !matches!(end, End::Stopping) {
        release(session.id, &service).await;
    }
    service.registry.remove(session.id);
    drop(busy);
    // Bytes nobody read make the close a reset, and the peer may lose with it
    // what it was just told.
    let mut nowhere = tokio::io::sink();
    let the_rest = tokio::io::copy(&mut reader, &mut nowhere);
    let (written, _) =
        tokio::join!(writing, tokio::time::timeout(service.limits.linger, the_rest));
    if let Err(e) = written {
        tracing::error!(conn_id = session.id, error = %e, "the writer of a connection died");
    }
}

/// What a connection held, whichever way it ended: its bindings, its turns at
/// the crons and the subscription ids it chose.
async fn release(conn_id: u64, service: &Service) {
    let router = &service.router;
    // H9: all shards at once, a slow one does not hold up the others.
    let mut shards = JoinSet::new();
    for i in 0..router.shard_count() {
        let shard = router.shard(i).clone();
        shards.spawn(async move { shard.drain_connection(ConnectionId(conn_id)).await });
    }
    // Not `join_all`: it panics when the runtime goes away under it.
    while let Some(released) = shards.join_next().await {
        if let Ok(Err(e)) = released {
            tracing::error!(conn_id, error = %e, "a shard kept what a connection held");
        }
    }
    service.crons.remove_connection(conn_id);
    router.names().drop_connection_subscriptions(conn_id);
}

struct Connection<'a> {
    reader: ConnReader,
    /// Read, and not handled yet.
    buf: BytesMut,
    scratch: Scratch,
    service: &'a Service,
    peer: Peer<'a>,
    window: Instant,
    handled_in_window: u32,
}

impl<'a> Connection<'a> {
    fn new(
        reader: ConnReader,
        session: &'a Session,
        service: &'a Service,
        stop: watch::Receiver<bool>,
    ) -> Self {
        let now = Instant::now();
        let period = service.limits.keepalive_interval;
        let mut look = tokio::time::interval_at(now + period, period);
        look.set_missed_tick_behavior(MissedTickBehavior::Delay);
        let peer = Peer { session, stop, heard: now, look, limits: &service.limits };
        Self {
            reader,
            buf: BytesMut::with_capacity(READ_BUFFER),
            scratch: Scratch::new(),
            service,
            peer,
            window: now,
            handled_in_window: 0,
        }
    }

    async fn run(&mut self) -> Result<Infallible, End> {
        self.handshake().await?;
        loop {
            while let Some(frame) = self.next_frame()? {
                self.wait_for_turn().await?;
                self.handle(frame).await?;
            }
            self.fill().await?;
        }
    }

    // ── Handshake ───────────────────────────────────────────────────────

    async fn handshake(&mut self) -> Result<(), End> {
        let has_to_auth = self.service.authenticator.requires_credentials();
        match tokio::time::timeout(HANDSHAKE_DEADLINE, self.greet(has_to_auth)).await {
            Ok(greeted) => greeted,
            Err(_) if has_to_auth => Err(self.refuse(ErrorCode::AuthRequired, "no Auth in time")),
            Err(_) => Err(End::Closed),
        }
    }

    async fn greet(&mut self, has_to_auth: bool) -> Result<(), End> {
        self.fill_to(HELLO_FRAME_SIZE).await?;
        let hello = self.buf.split_to(HELLO_FRAME_SIZE);
        if HelloFrame::parse(&hello).is_none() {
            tracing::warn!(conn_id = self.peer.session.id, "not a v2 client, closing");
            return Err(End::Closed);
        }
        if has_to_auth {
            self.authenticate().await?;
        }
        Ok(())
    }

    async fn authenticate(&mut self) -> Result<(), End> {
        self.fill_to(HEADER_SIZE).await?;
        let (action, body, _) = self.header().ok_or(End::Closed)?;
        // Before its size: AuthRequired stops a client that sends no token,
        // any other error it would try again.
        if action != Action::Auth.as_u16() {
            return Err(self.refuse(ErrorCode::AuthRequired, "the first frame is not Auth"));
        }
        if body > MAX_AUTH_BODY.min(self.service.limits.max_frame_size) {
            return Err(self.refuse(ErrorCode::InvalidLength, "Auth frame too large"));
        }
        self.fill_to(HEADER_SIZE + body).await?;
        let frame = self.buf.split_to(HEADER_SIZE + body);
        let token = Some(&frame[HEADER_SIZE..]);
        match self.service.authenticator.authenticate(&Credentials { token }) {
            AuthOutcome::Deny(code) => Err(self.refuse(code, "auth denied")),
            AuthOutcome::Allow(identity) => {
                let username = identity.username.as_deref();
                tracing::debug!(conn_id = self.peer.session.id, username, "auth accepted");
                self.peer.session.set_identity(identity);
                Ok(())
            }
        }
    }

    /// H2: the peer hears what is wrong with it, not that the broker stops.
    fn refuse(&self, code: ErrorCode, why: &str) -> End {
        tracing::warn!(conn_id = self.peer.session.id, ?code, "{why}, closing");
        End::Refused(code, 0)
    }

    // ── Frames ──────────────────────────────────────────────────────────

    /// Action, body size and seq of the frame at the front.
    fn header(&self) -> Option<(u16, usize, u64)> {
        let header = Header::ref_from_bytes(self.buf.get(..HEADER_SIZE)?).ok()?;
        Some((header.action.get(), header.msg_len.get() as usize, header.seq.get()))
    }

    /// The next frame, if all of it is here.
    fn next_frame(&mut self) -> Result<Option<Bytes>, End> {
        let Some((_, body, seq)) = self.header() else {
            return Ok(None);
        };
        let max = self.service.limits.max_frame_size;
        if body > max {
            let conn_id = self.peer.session.id;
            tracing::warn!(conn_id, body, max, "frame exceeds max_frame_size, closing");
            return Err(End::Refused(ErrorCode::InvalidLength, seq));
        }
        let size = HEADER_SIZE + body;
        Ok((self.buf.len() >= size).then(|| self.buf.split_to(size).freeze()))
    }

    /// Nothing is read meanwhile: a peer over its rate waits in its own socket,
    /// not in the memory of the broker.
    async fn wait_for_turn(&mut self) -> Result<(), End> {
        let limit = self.service.limits.max_ops_per_sec;
        if limit == 0 {
            return Ok(());
        }
        let over = self.window + RATE_WINDOW;
        if self.handled_in_window >= limit && Instant::now() < over {
            self.peer.unless_over(tokio::time::sleep_until(over)).await?;
            // It may have said plenty that is still unread.
            self.peer.heard = Instant::now();
        }
        if Instant::now() >= over {
            (self.window, self.handled_in_window) = (Instant::now(), 0);
        }
        self.handled_in_window += 1;
        Ok(())
    }

    async fn handle(&mut self, frame: Bytes) -> Result<(), End> {
        let session = self.peer.session;
        let done = dispatch(session, frame, &self.buf, self.service, &mut self.scratch).await;
        let Ok(answer) = done else {
            tracing::warn!(conn_id = session.id, "malformed frame, dropping connection");
            return Err(End::Closed);
        };
        if let Some(Err(answer)) = answer.map(|answer| session.offer(answer)) {
            self.peer.answer_in_turn(answer).await?;
        }
        // Its own Disconnect.
        match session.is_closed() {
            true => Err(End::Closed),
            false => Ok(()),
        }
    }

    // ── Bytes ───────────────────────────────────────────────────────────

    async fn fill_to(&mut self, len: usize) -> Result<(), End> {
        while self.buf.len() < len {
            self.fill().await?;
        }
        Ok(())
    }

    /// Read what there is, or wait for something to read.
    async fn fill(&mut self) -> Result<(), End> {
        if self.buf.capacity() - self.buf.len() < HEADER_SIZE {
            self.buf.reserve(READ_BUFFER);
        }
        let read = self.peer.unless_over(self.reader.read_buf(&mut self.buf)).await?;
        if !matches!(read, Ok(1..)) {
            tracing::debug!(conn_id = self.peer.session.id, ?read, "the peer hung up");
            return Err(End::Closed);
        }
        self.peer.heard = Instant::now();
        Ok(())
    }
}

/// The other side, and what ends a connection while it waits for something.
struct Peer<'a> {
    session: &'a Session,
    stop: watch::Receiver<bool>,
    heard: Instant,
    /// Time to look whether it is still there.
    look: Interval,
    limits: &'a Limits,
}

impl Peer<'_> {
    /// A peer that does not read its answers is not read either.
    async fn answer_in_turn(&mut self, answer: Bytes) -> Result<(), End> {
        let session = self.session;
        if !self.unless_over(session.send_in_turn(answer)).await? {
            return Err(End::Closed);
        }
        // It may have said plenty that is still unread.
        self.heard = Instant::now();
        Ok(())
    }

    async fn unless_over<T>(&mut self, event: impl Future<Output = T>) -> Result<T, End> {
        let mut event = pin!(event);
        loop {
            tokio::select! {
                biased;
                _ = self.stop.changed() => return Err(End::Stopping),
                () = self.session.closed() => return Err(End::Closed),
                happened = &mut event => return Ok(happened),
                _ = self.look.tick() => self.look_for()?,
            }
        }
    }

    /// A peer that is there answers the Ping, and is heard.
    fn look_for(&self) -> Result<(), End> {
        let silent = self.heard.elapsed();
        if silent > self.limits.idle_timeout {
            tracing::info!(conn_id = self.session.id, ?silent, "idle timeout, closing");
            return Err(End::Closed);
        }
        if silent > self.limits.keepalive_interval {
            let ping = Header::new(Action::Ping.as_u16(), 0, 0);
            // Without room there is plenty for it to read already.
            let _ = self.session.offer(Bytes::copy_from_slice(ping.as_bytes()));
        }
        Ok(())
    }
}
