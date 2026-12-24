//! Delivered messages the application has not taken yet.
//!
//! Every subscription has its own queue, and handing a message to one never
//! waits: the reader also carries the replies and the other subscriptions.
//! What bounds memory is the reader itself. It stops taking bytes off the
//! socket — which pushes back on the broker through TCP — when reading on
//! would help nobody:
//!
//! | Held | A reply is awaited | Some subscription is hungry | The reader |
//! |---|---|---|---|
//! | under half the limit | — | yes | reads |
//! | under half the limit | no | no | stops |
//! | over half the limit | no | — | stops |
//! | under the limit | yes | — | reads |
//! | over the limit | — | — | stops |

use std::sync::atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering::SeqCst};
use std::sync::Arc;

use tokio::sync::{mpsc, Notify};

use crate::consume::message::Message;

/// A subscription holding this many messages has enough to work on.
const QUEUE_HIGH: usize = 4096;
/// It is hungry again once it is down to this.
const QUEUE_LOW: usize = QUEUE_HIGH / 2;

/// Which marks to compare against: the reader stops at the high ones and
/// starts again at the low ones, so it does not flap once per message.
#[derive(Clone, Copy, PartialEq)]
pub(crate) enum Mark {
    High,
    Low,
}

/// Connection-wide totals, shared by the reader and every subscription.
#[derive(Debug)]
pub(crate) struct Backlog {
    limit_bytes: i64,
    /// Signed: a message can be taken before the reader has counted it.
    held_bytes: AtomicI64,
    /// How many wait for a reply that comes as a message.
    awaited: AtomicUsize,
    paused: AtomicBool,
    wake: Notify,
}

impl Backlog {
    pub fn new(limit_bytes: usize) -> Self {
        Self {
            limit_bytes: i64::try_from(limit_bytes).unwrap_or(i64::MAX),
            held_bytes: AtomicI64::new(0),
            awaited: AtomicUsize::new(0),
            paused: AtomicBool::new(false),
            wake: Notify::new(),
        }
    }

    /// Count what one frame put into the queues. Once per frame, not per
    /// message: the application's side writes the same cache line.
    #[inline]
    pub fn add(&self, bytes: usize) {
        self.held_bytes.fetch_add(bytes as i64, SeqCst);
    }

    /// Uncount what the application took. `true` when that crossed a mark below
    /// which a stopped reader may go on: the limit, or a quarter of it.
    #[inline]
    fn take(&self, bytes: usize) -> bool {
        let before = self.held_bytes.fetch_sub(bytes as i64, SeqCst);
        let after = before - bytes as i64;
        [self.limit_bytes, self.limit_bytes / 4]
            .iter()
            .any(|&mark| before >= mark && after < mark)
    }

    /// The reader goes on for a reply that comes as a message, as it does for
    /// any other, until this is dropped.
    pub fn await_message(&self) -> Awaited<'_> {
        self.awaited.fetch_add(1, SeqCst);
        self.nudge();
        Awaited(self)
    }

    pub fn awaited(&self) -> usize {
        self.awaited.load(SeqCst)
    }

    /// No low mark: whoever stopped at half the limit has to read for a reply.
    pub fn over_limit(&self) -> bool {
        self.held_bytes.load(SeqCst) >= self.limit_bytes
    }

    pub fn over_half(&self, mark: Mark) -> bool {
        let bytes = match mark {
            Mark::High => self.limit_bytes / 2,
            Mark::Low => self.limit_bytes / 4,
        };
        self.held_bytes.load(SeqCst) >= bytes
    }

    pub fn is_paused(&self) -> bool {
        self.paused.load(SeqCst)
    }

    /// Something changed that may let a stopped reader go on.
    #[inline]
    pub fn nudge(&self) {
        if self.paused.load(SeqCst) {
            self.wake.notify_one();
        }
    }

    /// Hold the reader while `must_stop` says so. `paused` is raised before
    /// the condition is read, and `nudge` reads it after the change: one of
    /// the two always sees the other.
    pub async fn hold_while(&self, must_stop: impl Fn(Mark) -> bool) {
        if !must_stop(Mark::High) {
            return;
        }
        self.paused.store(true, SeqCst);
        let _resumed = Resume(&self.paused);
        while must_stop(Mark::Low) {
            self.wake.notified().await;
        }
    }
}

/// Lowers `paused` on every way out, a cancelled session included.
struct Resume<'a>(&'a AtomicBool);

impl Drop for Resume<'_> {
    fn drop(&mut self) {
        self.0.store(false, SeqCst);
    }
}

/// Somebody waits for a reply that comes as a message.
pub(crate) struct Awaited<'a>(&'a Backlog);

impl Drop for Awaited<'_> {
    fn drop(&mut self) {
        self.0.awaited.fetch_sub(1, SeqCst);
    }
}

/// The registry's end of one subscription's queue.
#[derive(Clone)]
pub(crate) struct DeliveryTx {
    tx: mpsc::UnboundedSender<Message>,
    depth: Arc<AtomicUsize>,
}

/// The application's end.
pub(crate) struct DeliveryRx {
    rx: mpsc::UnboundedReceiver<Message>,
    depth: Arc<AtomicUsize>,
    backlog: Arc<Backlog>,
}

pub(crate) fn delivery_queue(backlog: Arc<Backlog>) -> (DeliveryTx, DeliveryRx) {
    let (tx, rx) = mpsc::unbounded_channel();
    let depth = Arc::new(AtomicUsize::new(0));
    (
        DeliveryTx {
            tx,
            depth: Arc::clone(&depth),
        },
        DeliveryRx { rx, depth, backlog },
    )
}

/// What handing over one message did.
pub(crate) struct Sent {
    pub bytes: usize,
    /// The queue has enough: time to look at whether to go on reading.
    pub full: bool,
}

impl DeliveryTx {
    /// Hand one message over. `None` when the application dropped its end.
    #[inline]
    pub fn send(&self, msg: Message) -> Option<Sent> {
        let bytes = msg.held_bytes();
        let depth = self.depth.fetch_add(1, SeqCst) + 1;
        if self.tx.send(msg).is_err() {
            return None;
        }
        Some(Sent {
            bytes,
            full: depth >= QUEUE_HIGH,
        })
    }

    pub fn is_hungry(&self, mark: Mark) -> bool {
        let depth = self.depth.load(SeqCst);
        match mark {
            Mark::High => depth < QUEUE_HIGH,
            Mark::Low => depth <= QUEUE_LOW,
        }
    }
}

impl DeliveryRx {
    #[inline]
    pub async fn recv(&mut self) -> Option<Message> {
        let msg = self.rx.recv().await?;
        self.took(1, msg.held_bytes());
        Some(msg)
    }

    pub async fn recv_many(&mut self, out: &mut Vec<Message>, max: usize) -> usize {
        let before = out.len();
        let n = self.rx.recv_many(out, max).await;
        self.took(n, out[before..].iter().map(Message::held_bytes).sum());
        n
    }

    /// Only the reader adds, and not while it is stopped, so each mark is
    /// crossed once per stop: that crossing is the only wakeup it needs.
    #[inline]
    fn took(&self, messages: usize, bytes: usize) {
        let depth = self.depth.fetch_sub(messages, SeqCst);
        if self.backlog.take(bytes) || (depth > QUEUE_LOW && depth - messages <= QUEUE_LOW) {
            self.backlog.nudge();
        }
    }

    #[cfg(test)]
    pub fn try_recv(&mut self) -> Result<Message, mpsc::error::TryRecvError> {
        let msg = self.rx.try_recv()?;
        self.took(1, msg.held_bytes());
        Ok(msg)
    }
}

impl Drop for DeliveryRx {
    fn drop(&mut self) {
        self.rx.close();
        while let Ok(msg) = self.rx.try_recv() {
            self.took(1, msg.held_bytes());
        }
        self.backlog.nudge();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[tokio::test]
    async fn whoever_stopped_at_the_limit_goes_on_below_it() {
        let backlog = Arc::new(Backlog::new(100));
        let (_tx, rx) = delivery_queue(Arc::clone(&backlog));
        backlog.add(120);
        let stopped = backlog.hold_while(|_| backlog.over_limit());
        let taken = async { rx.took(0, 30) };
        let both = async { tokio::join!(stopped, taken) };
        tokio::time::timeout(Duration::from_secs(1), both).await.expect("nobody woke it");
    }
}
