//! Queues: consumers of a stream that name the same group share one.

use arbitro_engine_v2::types::{QueueId, StreamId};

use super::{Inner, NameRegistry};

impl Inner {
    /// Its id is free once nobody holds it, so creates of one group at the same
    /// time never end up in two queues.
    pub(super) fn release_queue(&mut self, queue: QueueId) {
        // A fanout consumer has none, 0, which nobody ever held.
        let Some(refs) = self.queue_refs.get_mut(&queue) else {
            return;
        };
        *refs -= 1;
        if *refs == 0 {
            self.queue_refs.remove(&queue);
            self.queues_by_group.retain(|_, q| *q != queue);
            self.free_queues.push(queue.0);
        }
    }

    fn new_queue(&mut self) -> Option<QueueId> {
        if let Some(id) = self.free_queues.pop() {
            return Some(QueueId(id));
        }
        let id = self.next_queue;
        (id < NameRegistry::MAX_SLOT_COUNT).then(|| {
            self.next_queue += 1;
            QueueId(id)
        })
    }
}

impl NameRegistry {
    /// The queue of `group`, and one hold on it. A consumer keeps it as long as
    /// it is there, anybody else gives it back with [`Self::release_queue`].
    ///
    /// `None`: there are `MAX_SLOT_COUNT` already.
    pub fn get_or_create_queue(&self, stream: StreamId, group: &[u8]) -> Option<QueueId> {
        let mut g = self.inner.lock();
        let key = (stream, group.to_vec());
        let id = match g.queues_by_group.get(&key) {
            Some(&id) => id,
            None => {
                let id = g.new_queue()?;
                g.queues_by_group.insert(key, id);
                id
            }
        };
        *g.queue_refs.entry(id).or_insert(0) += 1;
        Some(id)
    }

    pub fn release_queue(&self, queue: QueueId) {
        self.inner.lock().release_queue(queue);
    }
}
