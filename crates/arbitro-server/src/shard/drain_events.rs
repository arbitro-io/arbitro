//! What the command worker tells the drain about messages it gave.
//!
//! One SPSC ring, read at the top of every cycle and applied in the order it
//! was written. Its own waiter is unused: after a push the command worker
//! releases the shard's `Gate`.
//!
//! None of these may be lost. A lost `Owed` is a message nobody gives again.
//! What the ring has no room for waits in order at the command worker, and so
//! does the snapshot: one that is visible has everything said before it in
//! the ring (`shard/outbox.rs`).

use arbitro_engine_v2::types::ConsumerId;
use arbitro_kit::stream::{Consumer, Producer, Ring};

use crate::shard::place::PlaceId;

/// One ack burst between two cycles, with room to spare.
pub(in crate::shard) const DRAIN_EVENT_CAP: usize = 2048;

pub(in crate::shard) type DrainEventRing =
    Ring<DrainEvent, DRAIN_EVENT_CAP, arbitro_kit::ParkWaiter>;
pub(in crate::shard) type DrainEventProducer =
    Producer<DrainEvent, DRAIN_EVENT_CAP, arbitro_kit::ParkWaiter>;
pub(in crate::shard) type DrainEventConsumer =
    Consumer<DrainEvent, DRAIN_EVENT_CAP, arbitro_kit::ParkWaiter>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::shard) enum DrainEvent {
    /// A message of this subject stopped being in flight.
    Credit {
        consumer_id: ConsumerId,
        subject_hash: u32,
    },
    /// `seq` was given at `place` and has to be given again.
    Owed { place: PlaceId, seq: u64 },
    /// Its id is recycled: nothing counted for it may stay.
    ConsumerRemoved { consumer_id: ConsumerId },
}
