//! One look at what every shard holds.

use arbitro_engine_v2::types::StreamId;
use arbitro_store::StreamUsage;

use crate::shard::ShardRouter;

pub(super) struct StreamState {
    pub id: u32,
    pub name: Vec<u8>,
    pub stored: StreamUsage,
}

#[derive(Default)]
pub(super) struct Survey {
    pub streams: Vec<StreamState>,
    pub consumers: usize,
    pub paused: usize,
    /// Delivered and not yet acked: the first number to rise when consumers
    /// cannot keep up.
    pub ack_pending: u64,
    /// Of the consumer with the most.
    pub max_ack_pending: u32,
}

impl Survey {
    /// A shard that does not answer holds nothing.
    pub async fn of(router: &ShardRouter) -> Self {
        let mut survey = Self::default();
        for i in 0..router.shard_count() {
            let shard = router.shard(i);
            let streams = shard.list_streams().await.map(|reply| reply.streams);
            for (id, name) in streams.unwrap_or_default() {
                let stored = router.store_for(StreamId(id)).lock().stream_usage(id);
                survey.streams.push(StreamState { id, name, stored });
            }
            for consumer in shard.consumer_states().await.unwrap_or_default() {
                survey.consumers += 1;
                survey.paused += usize::from(consumer.paused);
                survey.ack_pending += u64::from(consumer.ack_pending);
                survey.max_ack_pending = survey.max_ack_pending.max(consumer.ack_pending);
            }
        }
        survey
    }

    pub fn messages(&self) -> u64 {
        self.streams.iter().map(|stream| stream.stored.messages).sum()
    }

    pub fn bytes(&self) -> u64 {
        self.streams.iter().map(|stream| stream.stored.bytes).sum()
    }
}
