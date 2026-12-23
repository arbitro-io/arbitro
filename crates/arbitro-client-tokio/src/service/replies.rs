//! Replies on their way to the requests that wait for them.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, MutexGuard};

use bytes::Bytes;
use tokio::sync::oneshot;

use crate::consume::SubscriptionHandle;
use crate::error::ClientError;

type Waiting = HashMap<u64, oneshot::Sender<Bytes>>;

pub(super) struct Replies {
    /// Of every reply to this instance. The number of the request follows.
    prefix: String,
    next: AtomicU64,
    /// `None`: the service was closed.
    waiting: Mutex<Option<Waiting>>,
}

/// One reply. Whoever stops waiting for it drops this.
pub(super) struct Expected<'a> {
    replies: &'a Replies,
    number: u64,
    reply: oneshot::Receiver<Bytes>,
}

impl Replies {
    pub fn new(prefix: String) -> Self {
        let waiting = Mutex::new(Some(Waiting::new()));
        Self { prefix, next: AtomicU64::new(1), waiting }
    }

    fn waiting(&self) -> MutexGuard<'_, Option<Waiting>> {
        self.waiting.lock().expect("nobody panics holding it")
    }

    pub fn expect_one(&self) -> Result<Expected<'_>, ClientError> {
        let number = self.next.fetch_add(1, Ordering::Relaxed);
        let (tx, reply) = oneshot::channel();
        self.waiting().as_mut().ok_or(ClientError::ChannelClosed)?.insert(number, tx);
        Ok(Expected { replies: self, number, reply })
    }

    /// Hand them out. Acked even if nobody waits: none needs to come again.
    pub async fn take_from(&self, mut replies: SubscriptionHandle) {
        while let Some(msg) = replies.recv().await {
            self.arrived(msg.subject(), msg.payload());
            msg.ack();
        }
    }

    fn arrived(&self, subject: &[u8], reply: Bytes) {
        let number = subject.strip_prefix(self.prefix.as_bytes());
        let number = number.and_then(|n| std::str::from_utf8(n).ok()?.parse().ok());
        let asked = number.and_then(|n: u64| self.waiting().as_mut()?.remove(&n));
        if let Some(asked) = asked {
            // An error says that it gave up at this very moment.
            let _ = asked.send(reply);
        }
    }

    /// Nobody waits any longer, and nobody will.
    pub fn close(&self) {
        *self.waiting() = None;
    }
}

impl Expected<'_> {
    /// Where the reply has to be sent.
    pub fn subject(&self) -> String {
        format!("{}{}", self.replies.prefix, self.number)
    }

    pub async fn reply(mut self) -> Result<Bytes, ClientError> {
        (&mut self.reply).await.map_err(|_| ClientError::ChannelClosed)
    }
}

impl Drop for Expected<'_> {
    fn drop(&mut self) {
        if let Some(waiting) = self.replies.waiting().as_mut() {
            waiting.remove(&self.number);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_reply_finds_its_request() {
        let replies = Replies::new("r.".into());
        let (first, second) = (replies.expect_one().unwrap(), replies.expect_one().unwrap());
        replies.arrived(second.subject().as_bytes(), Bytes::from_static(b"2"));
        replies.arrived(first.subject().as_bytes(), Bytes::from_static(b"1"));
        replies.arrived(b"r.nonsense", Bytes::new());
        replies.arrived(b"r.999", Bytes::new());
        assert_eq!(&first.reply().await.unwrap()[..], b"1");
        assert_eq!(&second.reply().await.unwrap()[..], b"2");
    }

    #[test]
    fn a_request_that_gives_up_is_forgotten() {
        let replies = Replies::new("r.".into());
        drop(replies.expect_one().unwrap());
        assert!(replies.waiting().as_ref().unwrap().is_empty());
    }
}
