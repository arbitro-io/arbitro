//! The instances that wait for an event or a timeout.
//!
//! They live in the state stream. Every worker reads all of it, so whichever
//! gets the event knows the instance, and a new worker knows the old ones.

use std::collections::HashMap;
use std::sync::{Mutex, MutexGuard};
use std::time::Duration;

use tokio::sync::watch;
use tokio::time::timeout;
use tracing::warn;

use super::codec::{Names, News};
use crate::consume::message::Message;
use crate::consume::SubscriptionHandle;
use crate::error::ClientError;

/// An event may outrun the news that its instance waits.
const GRACE: Duration = Duration::from_secs(1);

/// Longest silence of the state stream while something it owes is missing.
const PATIENCE: Duration = Duration::from_secs(10);

pub(super) struct Parked {
    /// Of the message that parked it: tells this wait from any other.
    pub seq: u64,
    pub step: u16,
    pub state: Vec<u8>,
    pub context: Vec<u8>,
    /// How often its handler has failed here.
    pub failures: u8,
}

struct Slot {
    seq: u64,
    /// `None` while a handler has it.
    parked: Option<Parked>,
}

pub(super) struct Suspended {
    slots: Mutex<HashMap<String, Slot>>,
    /// Seq of the last message read. Whoever waits for news watches it.
    read: watch::Sender<u64>,
}

impl Suspended {
    pub fn new() -> Self {
        Self { slots: Mutex::new(HashMap::new()), read: watch::Sender::new(0) }
    }

    fn slots(&self) -> MutexGuard<'_, HashMap<String, Slot>> {
        self.slots.lock().expect("nothing panics while it has the slots")
    }

    // ── The state stream ────────────────────────────────────────────────

    /// Read up to `seq`.
    pub async fn catch_up(
        &self,
        names: &Names,
        from: &mut SubscriptionHandle,
        seq: u64,
    ) -> Result<(), ClientError> {
        while *self.read.borrow() < seq {
            let next = timeout(PATIENCE, from.recv()).await;
            let msg = next.map_err(|_| ClientError::Timeout)?.ok_or(ClientError::ChannelClosed)?;
            self.apply(names, &msg);
        }
        Ok(())
    }

    pub async fn follow(&self, names: &Names, mut from: SubscriptionHandle) {
        while let Some(msg) = from.recv().await {
            self.apply(names, &msg);
        }
    }

    /// After a reconnect the stream comes again from its start, so every
    /// message only touches what is older than itself.
    fn apply(&self, names: &Names, msg: &Message) {
        match names.news(msg.subject(), msg.seq, msg.data()) {
            Some(News::Parked { id, parked }) => self.park(id, parked),
            Some(News::Over { id, park }) => {
                self.over(id, |seq| seq < msg.seq && (park == 0 || park == seq));
            }
            None if msg.subject() == names.mark().as_bytes() => {}
            None => warn!(workflow = names.as_str(), seq = msg.seq, "not a message of its state"),
        }
        self.read.send_replace(msg.seq);
    }

    fn park(&self, id: &str, parked: Parked) {
        let mut slots = self.slots();
        if slots.get(id).is_none_or(|slot| slot.seq < parked.seq) {
            slots.insert(id.to_owned(), Slot { seq: parked.seq, parked: Some(parked) });
        }
    }

    /// Returns the seq of the park that ended.
    pub fn over(&self, id: &str, which: impl Fn(u64) -> bool) -> Option<u64> {
        let mut slots = self.slots();
        let seq = slots.get(id).map(|slot| slot.seq).filter(|seq| which(*seq))?;
        slots.remove(id);
        Some(seq)
    }

    /// Wait until the message with `seq` was read.
    pub async fn read_up_to(&self, seq: u64) -> Result<(), ClientError> {
        let mut read = self.read.subscribe();
        let reached = read.wait_for(|last| *last >= seq);
        timeout(PATIENCE, reached).await.map(drop).map_err(|_| ClientError::Timeout)
    }

    // ── Who handles it ──────────────────────────────────────────────────

    /// Take it, if it waits and nobody has it. `over` or `release` follows.
    pub fn claim(&self, id: &str, which: impl Fn(&Parked) -> bool) -> Option<Parked> {
        self.slots().get_mut(id)?.parked.take_if(|parked| which(parked))
    }

    /// Like `claim`, for an event that may have come too early.
    pub async fn claim_soon(&self, id: &str) -> Option<Parked> {
        let mut news = self.read.subscribe();
        let waiting = async {
            loop {
                if let Some(parked) = self.claim(id, |_| true) {
                    return Some(parked);
                }
                news.changed().await.ok()?;
            }
        };
        timeout(GRACE, waiting).await.ok().flatten()
    }

    /// It goes on waiting, unless its wait has ended meanwhile.
    pub fn release(&self, id: &str, parked: Parked) {
        if let Some(slot) = self.slots().get_mut(id).filter(|slot| slot.seq == parked.seq) {
            slot.parked = Some(parked);
        }
        self.read.send_modify(|_| {});
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parked(seq: u64) -> Parked {
        Parked { seq, step: 1, state: Vec::new(), context: Vec::new(), failures: 0 }
    }

    #[test]
    fn one_handler_at_a_time_has_it() {
        let all = Suspended::new();
        all.park("a", parked(5));
        let mut taken = all.claim("a", |_| true).unwrap();
        assert!(all.claim("a", |_| true).is_none());
        // The stream is read again: that does not free it.
        all.park("a", parked(5));
        assert!(all.claim("a", |_| true).is_none());
        taken.failures = 1;
        all.release("a", taken);
        assert_eq!(all.claim("a", |_| true).unwrap().failures, 1);
    }

    #[test]
    fn a_later_wait_is_not_touched_by_what_was_before() {
        let all = Suspended::new();
        all.park("a", parked(5));
        let taken = all.claim("a", |_| true).unwrap();
        all.park("a", parked(9));
        all.release("a", taken);
        all.park("a", parked(5));
        assert_eq!(all.over("a", |seq| seq < 6), None);
        assert_eq!(all.claim("a", |_| true).unwrap().seq, 9);
        assert_eq!(all.over("a", |seq| seq < 10), Some(9));
        assert_eq!(all.over("a", |_| true), None);
    }

    #[tokio::test]
    async fn an_event_waits_for_an_instance_that_is_about_to_park() {
        let all = Suspended::new();
        let early = all.claim_soon("a");
        let parks = async {
            tokio::task::yield_now().await;
            all.park("a", parked(5));
            all.read.send_replace(5);
        };
        assert_eq!(tokio::join!(early, parks).0.unwrap().seq, 5);
    }
}
