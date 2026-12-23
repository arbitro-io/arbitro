//! What a cycle has to tell the command worker. It is told before the frames
//! leave: an ack never overtakes the news of what it acks.

use arbitro_engine_v2::command::DeliveredEntry;

use crate::shard::place::PlaceId;
use crate::shard::shared::{DrainNotification, DrainSnapshot, NotifyProducer};

#[derive(Default)]
pub(in crate::shard) struct Notices {
    /// Given to bindings that will ack it, by binding.
    given: Vec<Vec<DeliveredEntry>>,
    /// Bindings with something in `given`.
    takers: Vec<u32>,
    /// Stepped over at a place, to be given later.
    held: Vec<(PlaceId, u64)>,
    /// Need no more giving at a place.
    done: Vec<(PlaceId, u64)>,
}

impl Notices {
    #[inline]
    pub(super) fn given(&mut self, binding: u32, entry: DeliveredEntry) {
        let i = binding as usize;
        if i >= self.given.len() {
            self.given.resize_with(i + 1, Vec::new);
        }
        if self.given[i].is_empty() {
            self.takers.push(binding);
        }
        self.given[i].push(entry);
    }

    pub(super) fn held(&mut self, place: PlaceId, seq: u64) {
        self.held.push((place, seq));
    }

    pub(super) fn done(&mut self, place: PlaceId, seq: u64) {
        self.done.push((place, seq));
    }

    pub(super) async fn send(&mut self, snap: &DrainSnapshot, ring: &mut NotifyProducer) {
        for (place, seq) in self.held.drain(..) {
            tell(ring, DrainNotification::Held { place, seq }).await;
        }
        for i in self.takers.drain(..) {
            let binding = &snap.bindings[i as usize];
            let given = DrainNotification::Delivered {
                binding_id: binding.binding_id,
                consumer_id: binding.consumer_id,
                queue_id: binding.queue_id,
                place: binding.place,
                entries: std::mem::take(&mut self.given[i as usize]),
            };
            tell(ring, given).await;
        }
        for (place, seq) in self.done.drain(..) {
            tell(ring, DrainNotification::Done { place, seq }).await;
        }
    }
}

/// Waits for room: a notice that is lost is a message nobody accounts for.
/// Returns early only when the command worker is gone.
pub(super) async fn tell(ring: &mut NotifyProducer, notice: DrainNotification) {
    if let Err(notice) = ring.try_send(notice) {
        ring.send_async_send(notice).await;
    }
}
