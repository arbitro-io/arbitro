//! Consumers: their ids, what a subscribe goes by and how far they got.

use arbitro_engine_v2::types::{ConsumerId, QueueId, StreamId};

use super::{slot, Inner, NameRegistry};
use crate::progress::{advance, Done, Progress, Slice};

impl Inner {
    /// `None` = no such consumer, or not ready yet. Ids are recycled: nothing
    /// may be noted for one that is free.
    fn stream_of(&self, id: ConsumerId) -> Option<StreamId> {
        self.hot.consumer_streams.get(id.0 as usize).copied().flatten()
    }

    fn drop_consumer(&mut self, key: &(StreamId, Vec<u8>)) -> Option<ConsumerId> {
        let id = self.consumers_by_name.remove(key)?;
        if let Some(queue) = self.consumer_queues.remove(&id) {
            self.release_queue(queue);
        }
        *slot(&mut self.hot.consumer_streams, id.0) = None;
        slot(&mut self.consumer_filters, id.0).clear();
        self.consumer_deliver.remove(&id);
        self.consumer_progress.remove(&id);
        // Nobody has to close them, and the next consumer gets this id.
        self.drop_subscriptions(|_, of| of == id);
        let _ = self.consumer_pool.free(id.0);
        Some(id)
    }
}

impl NameRegistry {
    /// The id of a consumer and whether it is new. `ConsumerId(u32::MAX)`: there
    /// are `MAX_SLOT_COUNT` already.
    pub fn get_or_create_consumer(&self, stream: StreamId, name: &[u8]) -> (ConsumerId, bool) {
        // Nothing for the snapshot: it is no consumer before it has its stream.
        let mut g = self.inner.lock();
        let key = (stream, name.to_vec());
        if let Some(&id) = g.consumers_by_name.get(&key) {
            return (id, false);
        }
        let Ok((id, _)) = g.consumer_pool.alloc() else {
            return (ConsumerId(u32::MAX), false);
        };
        g.consumers_by_name.insert(key, ConsumerId(id));
        (ConsumerId(id), true)
    }

    pub fn consumer_id(&self, stream: StreamId, name: &[u8]) -> Option<ConsumerId> {
        self.inner.lock().consumers_by_name.get(&(stream, name.to_vec())).copied()
    }

    /// Cold: looks at every consumer.
    pub fn consumer_name(&self, id: ConsumerId) -> Option<Vec<u8>> {
        let g = self.inner.lock();
        let mut all = g.consumers_by_name.iter();
        all.find_map(|((_, name), &c)| (c == id).then(|| name.clone()))
    }

    /// Everything known of it goes, and its id to the next consumer.
    pub fn remove_consumer(&self, stream: StreamId, name: &[u8]) -> Option<ConsumerId> {
        self.with_inner_swap(|g| g.drop_consumer(&(stream, name.to_vec())))
    }

    /// The same, by id. Returns its name.
    pub fn remove_consumer_by_id(&self, id: ConsumerId) -> Option<Vec<u8>> {
        self.with_inner_swap(|g| {
            let mut all = g.consumers_by_name.iter();
            let key = all.find_map(|(key, &c)| (c == id).then(|| key.clone()))?;
            g.drop_consumer(&key)?;
            Some(key.1)
        })
    }

    pub fn consumers_for_stream(&self, stream: StreamId) -> Vec<ConsumerId> {
        let hot = self.hot.load();
        let all = hot.consumer_streams.iter().enumerate();
        all.filter(|(_, of)| **of == Some(stream)).map(|(id, _)| ConsumerId(id as u32)).collect()
    }

    /// Makes it a consumer for ackers and subscribers: call it last.
    pub fn set_consumer_stream(&self, id: ConsumerId, stream: StreamId) {
        self.with_inner_swap(|g| *slot(&mut g.hot.consumer_streams, id.0) = Some(stream));
    }

    #[inline]
    pub fn consumer_stream(&self, id: ConsumerId) -> Option<StreamId> {
        self.hot.load().consumer_streams.get(id.0 as usize).copied().flatten()
    }

    /// The hold on `queue` goes over to the consumer.
    pub fn set_consumer_queue(&self, id: ConsumerId, queue: QueueId) {
        self.inner.lock().consumer_queues.insert(id, queue);
    }

    pub fn consumer_queue(&self, id: ConsumerId) -> Option<QueueId> {
        self.inner.lock().consumer_queues.get(&id).copied()
    }

    pub fn set_consumer_filter(&self, id: ConsumerId, filter: &[u8]) {
        *slot(&mut self.inner.lock().consumer_filters, id.0) = filter.to_vec();
    }

    /// Empty = none.
    pub fn consumer_filter(&self, id: ConsumerId) -> Vec<u8> {
        let g = self.inner.lock();
        g.consumer_filters.get(id.0 as usize).cloned().unwrap_or_default()
    }

    /// The filters of the other consumers of `stream`.
    pub fn sibling_consumer_filters(&self, stream: StreamId, except: ConsumerId) -> Vec<Vec<u8>> {
        let g = self.inner.lock();
        let siblings = g.consumers_by_name.values();
        let siblings = siblings.filter(|&&c| c != except && g.stream_of(c) == Some(stream));
        let filters = siblings.filter_map(|c| g.consumer_filters.get(c.0 as usize));
        filters.filter(|f| !f.is_empty()).cloned().collect()
    }

    pub fn set_consumer_deliver_policy(&self, id: ConsumerId, policy: u8, start_seq: u64) {
        self.inner.lock().consumer_deliver.insert(id, (policy, start_seq));
    }

    /// The deliver policy of the wire and its `start_seq`.
    pub fn consumer_deliver_policy(&self, id: ConsumerId) -> Option<(u8, u64)> {
        self.inner.lock().consumer_deliver.get(&id).copied()
    }

    /// For whoever keeps `(id, generation)`: is it still the same consumer?
    pub fn is_consumer_current(&self, id: ConsumerId, generation: u32) -> bool {
        self.inner.lock().consumer_pool.is_current(id.0, generation)
    }

    /// How often this id was given out. `None` = never.
    pub fn consumer_generation(&self, id: ConsumerId) -> Option<u32> {
        self.inner.lock().consumer_pool.generation(id.0)
    }

    /// How far `id` got, in full: a slice that is not in `now` is forgotten.
    /// None of the others goes back.
    pub fn set_consumer_progress(&self, id: ConsumerId, mut now: Progress) {
        let mut g = self.inner.lock();
        if g.stream_of(id).is_none() {
            return;
        }
        let before = g.consumer_progress.entry(id).or_default();
        for (slice, done) in &mut now {
            if let Some(known) = before.remove(slice).filter(|known| known.is_past(done)) {
                *done = known;
            }
        }
        *before = now;
    }

    /// What one record of the command log says about it.
    pub fn restore_consumer_progress(&self, id: ConsumerId, slice: Slice, done: Done) {
        let mut g = self.inner.lock();
        if g.stream_of(id).is_some() {
            advance(g.consumer_progress.entry(id).or_default(), slice, done);
        }
    }

    pub fn consumer_progress(&self, id: ConsumerId) -> Progress {
        self.inner.lock().consumer_progress.get(&id).cloned().unwrap_or_default()
    }

    /// `(consumer, generation of its id, progress)` for all of them. Cold:
    /// one short lock per sweep of the persister.
    pub fn progress_snapshot(&self) -> Vec<(ConsumerId, u32, Progress)> {
        let g = self.inner.lock();
        let generation = |id: ConsumerId| g.consumer_pool.generation(id.0).unwrap_or(0);
        let all = g.consumer_progress.iter();
        all.map(|(&id, progress)| (id, generation(id), progress.clone())).collect()
    }
}
