//! Service-to-service RPC: `client.service("name")` builder, `svc.request()`,
//! and `svc.handle()` for registering handlers that auto-reply.
//!
//! Start the same service in as many processes as you like: they share its
//! requests, and each gets the replies to its own. A request that is not
//! finished when its instance dies goes to another one, so a handler has to
//! stand being called twice for the same request.

use std::collections::HashMap;
use std::future::Future;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use arbitro_proto::v2::ingress::pub_with_reply::encode_reply_to;
use bytes::Bytes;
use tokio::time::timeout;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

use crate::client::Client;
use crate::consume::message::Message;
use crate::error::ClientError;
use crate::manage::number_in;
use crate::workers::handler;

mod builder;
mod handlers;
mod names;
mod replies;
mod worker;

pub use builder::ServiceBuilder;
use handlers::{Handlers, Run};
use replies::Replies;

/// Error returned by a service handler.
///
/// Any error type that implements `std::error::Error + Send + Sync` can be
/// converted with `?`. The request is handled again a little later, by any
/// instance. The requester is not told.
pub type HandlerError = Box<dyn std::error::Error + Send + Sync>;

/// Result returned by a service handler.
///
/// - `Ok(bytes)` — `bytes` go to the requester, if it waits for a reply, and
///   the request is done. An empty `Vec` is no reply.
/// - `Err(_)` — the request is handled again a little later.
pub type HandlerResult = Result<Vec<u8>, HandlerError>;

/// Incoming service request.
///
/// A read-only view over the delivered message. Ack/nack/reply are managed
/// by the framework based on the handler's returned [`HandlerResult`], so
/// this type intentionally does not expose them.
#[derive(Debug)]
pub struct Request {
    subject: Box<[u8]>,
    payload: Bytes,
    has_reply: bool,
    seq: u64,
    consumer_id: u32,
}

impl Request {
    fn of(msg: &Message) -> Self {
        Self {
            subject: msg.subject().into(),
            payload: msg.payload(),
            has_reply: msg.has_reply_to(),
            seq: msg.seq,
            consumer_id: msg.consumer_id,
        }
    }

    /// Full subject the message was published to (e.g., `_svc.orders.m.charge`).
    #[inline]
    pub fn subject(&self) -> &[u8] {
        &self.subject
    }

    /// The method that was called (e.g., `charge`). `None` if it is not one of
    /// the service `service_name`.
    pub fn method(&self, service_name: &str) -> Option<&[u8]> {
        let method = self.subject.strip_prefix(names::methods(service_name).as_bytes());
        method.filter(|method| !method.is_empty())
    }

    /// Payload bytes (zero-copy `Bytes` handle).
    #[inline]
    pub fn payload(&self) -> Bytes {
        self.payload.clone()
    }

    /// Payload bytes as a slice.
    #[inline]
    pub fn data(&self) -> &[u8] {
        &self.payload
    }

    /// `true` if the request has a reply address — the requester is
    /// waiting for a response. `false` for fire-and-forget sends.
    #[inline]
    pub fn has_reply(&self) -> bool {
        self.has_reply
    }

    /// Delivery sequence number assigned by the broker.
    #[inline]
    pub fn seq(&self) -> u64 {
        self.seq
    }

    /// Consumer that received this request.
    #[inline]
    pub fn consumer_id(&self) -> u32 {
        self.consumer_id
    }
}

/// A named service that can handle incoming RPC requests and make outgoing
/// requests to other services.
///
/// Created via [`Client::service`]. Dropping it closes it.
pub struct Service {
    name: String,
    stream_id: u32,
    client: Client,
    replies: Arc<Replies>,
    /// Of the services called so far.
    streams: Mutex<HashMap<String, u32>>,
    handlers: Arc<Handlers>,
    stop: CancellationToken,
    running: TaskTracker,
}

impl std::fmt::Debug for Service {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Service")
            .field("name", &self.name)
            .field("stream_id", &self.stream_id)
            .finish()
    }
}

impl Service {
    /// The service name.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// The stream_id backing this service.
    pub fn stream_id(&self) -> u32 {
        self.stream_id
    }

    /// Send a request to another service and wait for the reply.
    ///
    /// `target` is the service name (e.g., "payments").
    /// `method` is the subject suffix (e.g., "charge").
    /// `Err(Timeout)` when no reply came within `timeout_ms`: the request may
    /// still be carried out. `Err(ChannelClosed)` when this service is closed.
    pub async fn request(
        &self,
        target: &str,
        method: &[u8],
        payload: Bytes,
        timeout_ms: u64,
    ) -> Result<Bytes, ClientError> {
        let expected = self.replies.expect_one()?;
        let _awaited = self.client.inner.backlog.await_message();
        let asked = async {
            let stream = self.stream_of(target).await?;
            let reply_to = encode_reply_to(self.stream_id, expected.subject().as_bytes());
            let subject = names::call(target, method);
            self.client.publish_with_reply(stream, &subject, &reply_to, payload).await?;
            expected.reply().await
        };
        let answered = timeout(Duration::from_millis(timeout_ms), asked).await;
        answered.unwrap_or(Err(ClientError::Timeout))
    }

    /// Fire-and-forget send to another service (no reply expected).
    pub async fn send(
        &self,
        target: &str,
        method: &[u8],
        payload: Bytes,
    ) -> Result<(), ClientError> {
        let stream = self.stream_of(target).await?;
        self.client.publish(stream, &names::call(target, method), payload)
    }

    /// Register a handler for the requests to `method`, and to what is below
    /// it: `card` also gets `card.charge`, unless that has a handler too. The
    /// newer one counts when there are two for the same method.
    ///
    /// The handler receives a [`Request`] and returns a [`HandlerResult`]. It
    /// never touches ack, nack or reply itself. One that panics or returns an
    /// error is called again a little later.
    ///
    /// It stays until [`ServiceHandle::stop`] or [`close`](Self::close).
    pub fn handle<F, Fut>(&self, method: &[u8], run: F) -> ServiceHandle
    where
        F: Fn(Request) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = HandlerResult> + Send + 'static,
    {
        let run = handler(run);
        self.handlers.add(method, Arc::clone(&run));
        ServiceHandle { handlers: Arc::clone(&self.handlers), run }
    }

    fn streams(&self) -> MutexGuard<'_, HashMap<String, u32>> {
        self.streams.lock().expect("nobody panics holding it")
    }

    /// Asked once: the id comes from the name, so it is the same for ever.
    async fn stream_of(&self, service: &str) -> Result<u32, ClientError> {
        let known = self.streams().get(service).copied();
        if let Some(stream) = known {
            return Ok(stream);
        }
        let stream = self.client.get_stream(names::stream(service).as_bytes()).await?;
        let stream = number_in(&stream)? as u32;
        self.streams().insert(service.to_owned(), stream);
        Ok(stream)
    }

    /// Take no more requests, and end the ones that wait for a reply. The
    /// handlers that run are finished: wait for [`stopped`](Self::stopped)
    /// before closing the client.
    pub fn close(&self) {
        self.replies.close();
        self.stop.cancel();
    }

    /// Resolves when the service was closed and its last handler is done.
    pub async fn stopped(&self) {
        self.running.wait().await;
    }
}

impl Drop for Service {
    fn drop(&mut self) {
        self.close();
    }
}

/// A registered service handler. Dropping it changes nothing.
pub struct ServiceHandle {
    handlers: Arc<Handlers>,
    run: Run,
}

impl ServiceHandle {
    /// Its handler is not called again.
    pub fn stop(&self) {
        self.handlers.remove(&self.run);
    }
}

impl std::fmt::Debug for ServiceHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ServiceHandle").finish_non_exhaustive()
    }
}

impl Client {
    /// Create a service builder. Call `.build().await` to finalize.
    ///
    /// A `Service` provides both request and handler capabilities:
    /// - `svc.request("target", method, payload, timeout)` — RPC call
    /// - `svc.handle(method, handler)` — register a request handler
    /// - `svc.send("target", method, payload)` — fire-and-forget
    pub fn service(&self, name: &str) -> ServiceBuilder {
        ServiceBuilder::new(self.clone(), name)
    }
}
