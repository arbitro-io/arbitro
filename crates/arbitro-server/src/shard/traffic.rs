//! What went through a shard, or through all of them.

use std::iter::Sum;
use std::sync::atomic::{AtomicU64, Ordering};

use arbitro_engine_v2::EngineMetrics;

/// Messages since the broker started.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Traffic {
    pub published: u64,
    /// Once per copy: a redelivery counts again.
    pub delivered: u64,
    pub acked: u64,
    /// Acks of what was not in flight, or not any more.
    pub ack_not_found: u64,
    pub nacked: u64,
    pub nack_not_found: u64,
}

impl Traffic {
    pub(super) fn read(published: &AtomicU64, engine: &EngineMetrics) -> Self {
        let read = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
        Self {
            published: read(published),
            delivered: read(&engine.delivered),
            acked: read(&engine.acked),
            ack_not_found: read(&engine.ack_not_found),
            nacked: read(&engine.nacked),
            nack_not_found: read(&engine.nack_not_found),
        }
    }

    pub fn since(self, earlier: Self) -> Self {
        self.with(earlier, |now, then| now - then)
    }

    fn with(self, other: Self, f: impl Fn(u64, u64) -> u64) -> Self {
        Self {
            published: f(self.published, other.published),
            delivered: f(self.delivered, other.delivered),
            acked: f(self.acked, other.acked),
            ack_not_found: f(self.ack_not_found, other.ack_not_found),
            nacked: f(self.nacked, other.nacked),
            nack_not_found: f(self.nack_not_found, other.nack_not_found),
        }
    }
}

impl Sum for Traffic {
    fn sum<I: Iterator<Item = Self>>(shards: I) -> Self {
        shards.fold(Self::default(), |all, shard| all.with(shard, |a, b| a + b))
    }
}
