//! Pending request map: `seq -> kit::OneShotAsyncSender<RequestResult>`.
//!
//! Insert before send, remove on `RepOk` / `RepError`. On disconnect,
//! [`Pending::drain_disconnected`] resolves every entry with
//! `ClientError::Disconnected` so callers awaiting a [`ReplySlot`] wake.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;

use arbitro_kit::route::{OneShotAsync, OneShotAsyncReceiver, OneShotAsyncSender};

use crate::error::{ClientError, RequestResult};

/// H19: hard cap on the number of in-flight requests one client can have
/// outstanding. Without this, a server that has stopped replying (or a
/// reply path bug) keeps growing the `Pending` map until the host runs
/// out of memory. 100k entries × ~80 B/entry ≈ 8 MiB, well below any
/// modern client's memory budget but large enough that benign bursts
/// never hit the limit.
const DEFAULT_MAX_INFLIGHT: usize = 100_000;

#[derive(Default)]
pub(crate) struct Pending {
    map: Mutex<HashMap<u64, OneShotAsyncSender<RequestResult>>>,
}

impl std::fmt::Debug for Pending {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Pending").field("len", &self.len()).finish()
    }
}

/// The reply one request is waiting for. Dropping it — a cancelled call, a
/// timeout, a frame that never left — frees the entry in the map.
pub(crate) struct ReplySlot {
    seq: u64,
    reply: Option<OneShotAsyncReceiver<RequestResult>>,
    pending: Arc<Pending>,
}

impl ReplySlot {
    /// The broker's reply, or [`ClientError::Timeout`] after `budget`.
    pub async fn wait(mut self, budget: Duration) -> RequestResult {
        let Some(reply) = self.reply.take() else {
            return Err(ClientError::ChannelClosed);
        };
        let forget = Forget(&self.pending, self.seq);
        match tokio::time::timeout(budget, reply.recv_async()).await {
            // Resolved: whoever sent this already took the entry out.
            Ok(got) => {
                std::mem::forget(forget);
                got.unwrap_or(Err(ClientError::ChannelClosed))
            }
            Err(_) => Err(ClientError::Timeout),
        }
    }
}

impl Drop for ReplySlot {
    fn drop(&mut self) {
        if self.reply.is_some() {
            self.pending.cancel(self.seq);
        }
    }
}

struct Forget<'a>(&'a Pending, u64);

impl Drop for Forget<'_> {
    fn drop(&mut self) {
        self.0.cancel(self.1);
    }
}

impl Pending {
    pub fn new() -> Self {
        Self {
            map: Mutex::new(HashMap::new()),
        }
    }

    /// Reserve a slot for `seq`. H19: at the cap this is
    /// [`ClientError::QueueFull`] — transient, and the caller must not send
    /// a frame whose reply would have nowhere to go.
    pub fn register(self: &Arc<Self>, seq: u64) -> Result<ReplySlot, ClientError> {
        let (tx, rx) = OneShotAsync::<RequestResult>::new();
        let mut g = self.map.lock().unwrap();
        if g.len() >= DEFAULT_MAX_INFLIGHT {
            return Err(ClientError::QueueFull);
        }
        g.insert(seq, tx);
        Ok(ReplySlot {
            seq,
            reply: Some(rx),
            pending: Arc::clone(self),
        })
    }

    /// Resolve `seq` with success. `false` when nobody was waiting.
    #[inline]
    pub fn complete_ok(&self, seq: u64, payload: Bytes) -> bool {
        self.complete(seq, Ok(payload))
    }

    /// Resolve `seq` with a wire error code. `false` when nobody was waiting.
    #[inline]
    pub fn complete_err(&self, seq: u64, code: u16) -> bool {
        self.complete(seq, Err(ClientError::from_wire_code(code)))
    }

    #[inline]
    fn complete(&self, seq: u64, result: RequestResult) -> bool {
        // Taken out first, so the wake does not run under the lock.
        let waiter = self.map.lock().unwrap().remove(&seq);
        match waiter {
            Some(tx) => {
                tx.send(result);
                true
            }
            None => false,
        }
    }

    fn cancel(&self, seq: u64) {
        self.map.lock().unwrap().remove(&seq);
    }

    /// Resolve every pending entry with `Disconnected`. Called on session
    /// teardown so awaiting callers wake instead of hanging forever.
    pub fn drain_disconnected(&self) {
        let drained: Vec<_> = {
            let mut g = self.map.lock().unwrap();
            g.drain().map(|(_, tx)| tx).collect()
        };
        for tx in drained {
            tx.send(Err(ClientError::Disconnected));
        }
    }

    /// Whether the reply to `seq` is still to come.
    pub fn awaits(&self, seq: u64) -> bool {
        self.map.lock().unwrap().contains_key(&seq)
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.map.lock().unwrap().len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    const LONG: Duration = Duration::from_secs(5);

    #[tokio::test]
    async fn insert_remove_does_not_dangle() {
        let p = Arc::new(Pending::new());
        let slot = p.register(1).unwrap();
        assert_eq!(p.len(), 1);
        p.complete_ok(1, Bytes::from_static(b"pong"));
        assert_eq!(&slot.wait(LONG).await.unwrap()[..], b"pong");
        assert_eq!(p.len(), 0);
    }

    #[tokio::test]
    async fn drain_on_disconnect_wakes_all_with_disconnected() {
        let p = Arc::new(Pending::new());
        let slots: Vec<_> = (1u64..=8).map(|seq| p.register(seq).unwrap()).collect();
        assert_eq!(p.len(), 8);

        let p2 = Arc::clone(&p);
        tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            p2.drain_disconnected();
        });

        for slot in slots {
            let result = slot.wait(LONG).await;
            assert!(
                matches!(result, Err(ClientError::Disconnected)),
                "expected Disconnected, got {result:?}"
            );
        }
        assert_eq!(p.len(), 0);
    }

    /// A caller that gives up must not leave its entry in the map: nothing
    /// else would ever take it out if the broker does not answer.
    #[tokio::test]
    async fn giving_up_frees_the_slot() {
        let p = Arc::new(Pending::new());
        drop(p.register(1).unwrap());
        assert_eq!(p.len(), 0, "never awaited");

        let r = p.register(2).unwrap().wait(Duration::from_millis(5)).await;
        assert!(matches!(r, Err(ClientError::Timeout)), "got {r:?}");
        assert_eq!(p.len(), 0, "timed out");

        let mut call = Box::pin(p.register(3).unwrap().wait(LONG));
        tokio::select! {
            biased;
            _ = &mut call => panic!("nobody answered"),
            _ = tokio::task::yield_now() => {}
        }
        drop(call);
        assert_eq!(p.len(), 0, "cancelled half-way");
    }

    #[tokio::test]
    async fn the_cap_is_a_transient_refusal() {
        let p = Arc::new(Pending::new());
        let held: Vec<_> = (0..DEFAULT_MAX_INFLIGHT as u64)
            .map(|seq| p.register(seq).unwrap())
            .collect();
        let over = p.register(u64::MAX);
        assert!(matches!(over, Err(ClientError::QueueFull)));
        drop(held);
        assert!(p.register(u64::MAX).is_ok());
    }
}
