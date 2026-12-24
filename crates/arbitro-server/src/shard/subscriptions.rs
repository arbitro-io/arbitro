//! Connections and what they are subscribed to.

use arbitro_common::{progress, Progress};
use arbitro_engine_v2::catalog::Binding;
use arbitro_engine_v2::types::*;
use bytes::Bytes;
use tokio::sync::mpsc;

use crate::shard::command::*;
use crate::shard::deliveries::After;
use crate::shard::ledger::Reader;
use crate::shard::place::{filters, Addressee, Filters};
use crate::shard::worker::{ActiveBinding, CommandWorker};

impl CommandWorker {
    pub(super) fn handle_subscribe(&mut self, cmd: SubscribeCmd) {
        let connection_id = cmd.connection_id;
        let subscribed =
            cmd.entries.into_iter().map(|entry| self.open(connection_id, entry)).collect();
        // Once for all of them: each time copies the match tables.
        self.tell_drain();
        let _ = cmd.reply.send(subscribed);
    }

    /// `false`: the connection or the consumer is gone.
    fn open(&mut self, connection_id: ConnectionId, entry: SubscribeEntry) -> bool {
        let SubscribeEntry { config, deliver_policy, start_seq } = entry;
        let asked = Asked {
            connection_id,
            consumer_id: config.consumer_id,
            subscription_id: config.id,
            filters: filters(config.filters.clone()),
            origin: first_allowed(deliver_policy, start_seq),
        };
        // Its consumer may have been deleted while this was on its way.
        self.engine.create_subscription(config).is_ok() && self.bind(asked)
    }

    fn bind(&mut self, asked: Asked) -> bool {
        // First of all: a binding without a connection would never be retired.
        let session = self.registry.session(asked.connection_id.0);
        session.is_some_and(|session| self.attach(asked, session.queue()))
    }

    pub(super) fn attach(&mut self, asked: Asked, write_tx: mpsc::Sender<Bytes>) -> bool {
        let conn = asked.connection_id;
        let (bound, events) = self.engine.subscribe(conn, asked.subscription_id);
        // What this one replaces leaves its place before the new one asks.
        self.apply(&events, After::GiveAgain);
        let Ok(binding_id) = bound else {
            return false;
        };
        let Some(b) = self.engine.ctx().catalog.binding(binding_id) else {
            return false;
        };
        let (stream_id, queue_id, external_sub_id) = (b.stream_id, b.queue_id, b.external_sub_id);
        let (max_inflight, fire_and_forget) = (b.max_inflight, b.fire_and_forget);
        let addressee = addressee(queue_id, asked.consumer_id);
        if !fire_and_forget {
            self.recall(addressee);
        }
        let end = self.store.lock().info().last_seq + 1;
        let place = self.ledger.join(
            binding_id,
            Reader {
                addressee,
                filters: asked.filters,
                acks: !fire_and_forget,
                origin: asked.origin,
                end,
            },
        );
        self.bindings.push(ActiveBinding {
            binding_id,
            connection_id: conn,
            consumer_id: asked.consumer_id,
            subscription_id: asked.subscription_id,
            group_idx: u32::MAX,
            external_sub_id,
            stream_id,
            queue_id,
            place,
            max_inflight,
            fire_and_forget,
            write_tx,
        });
        self.outbox.snapshot_due();
        true
    }

    /// Take up what was put down before the broker started, unless the ledger
    /// already goes by something newer.
    pub(super) fn recall(&mut self, addressee: Addressee) {
        if self.ledger.knows(addressee) {
            return;
        }
        let known = match addressee {
            Addressee::Consumer(consumer) => self.names.consumer_progress(consumer),
            Addressee::Queue(queue) => self.group_progress(queue),
        };
        self.ledger.recall(addressee, known);
    }

    /// It was put down with one of them, and another may be the first now.
    fn group_progress(&self, queue: QueueId) -> Progress {
        let mut known = Progress::default();
        for (consumer, _, of, _) in self.engine.list_consumers() {
            if of == queue {
                for (slice, done) in self.names.consumer_progress(consumer) {
                    progress::advance(&mut known, slice, done);
                }
            }
        }
        known
    }

    pub(super) fn handle_unsubscribe(&mut self, cmd: UnsubscribeCmd) {
        // What they were given and never acked has to be known to be given again.
        self.drain_notifications();
        let catalog = &self.engine.ctx().catalog;
        let mut ending = Vec::with_capacity(cmd.ending.len());
        for Ending { consumer_id, only } in cmd.ending {
            let one = only.and_then(|id| catalog.binding_id_of(id));
            let of = match only {
                Some(_) => one.as_slice(),
                None => catalog.bindings_for_consumer(consumer_id),
            };
            let ends = |b: &Binding| {
                b.connection_id == cmd.connection_id && b.consumer_id == consumer_id
            };
            ending.extend(of.iter().filter(|&&id| catalog.binding(id).is_some_and(ends)));
        }
        let events = self.engine.unsubscribe(&ending);
        self.apply(&events, After::GiveAgain);
        // Once for all of them, as in `handle_subscribe`.
        self.tell_drain();
        let _ = cmd.reply.send(());
    }

    pub(super) fn handle_open_connection(&mut self, cmd: OpenConnectionCmd) {
        self.engine.open_connection(cmd.connection_id, cmd.node_id);
        let _ = cmd.reply.send(());
    }

    pub(super) fn handle_drain_connection(&mut self, cmd: DrainConnectionCmd) {
        // What it was given and never acked has to be known to be given again.
        self.drain_notifications();
        let events = self.engine.mark_connection_dead(cmd.connection_id);
        self.apply(&events, After::GiveAgain);
        self.tell_drain();
        let _ = cmd.reply.send(());
    }
}

/// A subscription as the client asked for it.
pub(super) struct Asked {
    pub connection_id: ConnectionId,
    pub consumer_id: ConsumerId,
    pub subscription_id: SubscriptionId,
    pub filters: Filters,
    /// First seq its deliver policy allows.
    pub origin: u64,
}

/// Who a consumer's messages are for. Queue 0 = no group: everyone gets a copy.
pub(super) fn addressee(queue: QueueId, consumer: ConsumerId) -> Addressee {
    match queue {
        QueueId(0) => Addressee::Consumer(consumer),
        group => Addressee::Queue(group),
    }
}

/// First seq `deliver_policy` allows. `New` (1) carries the last seq there was
/// when the consumer was created, `ByStartSeq` (2) the one to start with.
fn first_allowed(deliver_policy: u8, start_seq: u64) -> u64 {
    match deliver_policy {
        1 => start_seq.saturating_add(1),
        2 => start_seq.max(1),
        _ => 1,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::shard::worker::tests::test_worker;
    use crate::transport::socket::connected;
    use arbitro_engine_v2::catalog::{ConsumerConfig, StreamConfig, SubscriptionConfig};
    use std::sync::Arc;
    use tokio::sync::oneshot;

    fn entry(id: u32, consumer: u32) -> SubscribeEntry {
        let config = SubscriptionConfig {
            id: SubscriptionId(id),
            external_id: id,
            stream_id: StreamId(1),
            consumer_id: ConsumerId(consumer),
            filters: vec![format!("s.{id}").into_bytes()],
        };
        SubscribeEntry { config, deliver_policy: 0, start_seq: 0 }
    }

    /// One for each subscription made a batch of them take time by the square.
    #[tokio::test]
    async fn a_batch_makes_one_snapshot_and_ends_only_its_own() {
        let (mut w, _events) = test_worker();
        let stream = StreamConfig { id: StreamId(1), name: b"s".to_vec() };
        w.engine.create_stream(stream).unwrap();
        let consumer = ConsumerConfig {
            id: ConsumerId(1),
            queue_id: QueueId(0),
            stream_id: StreamId(1),
            durable: true,
            ack_policy: AckPolicy::Explicit,
            max_inflight: 10,
            ack_wait_ms: 0,
            max_nack: 0,
            filter: Box::default(),
        };
        w.engine.create_consumer(consumer).unwrap();
        let (_peer, writer) = connected().await;
        let (session, _writing) = w.registry.register(writer);
        let connection_id = ConnectionId(session.id);
        w.engine.open_connection(connection_id, NodeId(1));

        let before = w.snapshot.load();
        assert!(w.open(connection_id, entry(1, 1)));
        assert!(Arc::ptr_eq(&before, &w.snapshot.load()), "the drain was told of the first");

        let (reply, answer) = oneshot::channel();
        let entries = vec![entry(2, 1), entry(3, 99), entry(4, 1)];
        w.handle_subscribe(SubscribeCmd { connection_id, entries, reply });
        assert_eq!(answer.await.unwrap(), [true, false, true]);
        assert_eq!(w.snapshot.load().bindings.len(), 3);

        let end = |w: &mut CommandWorker, conn, ending: Vec<Ending>| {
            let (reply, _) = oneshot::channel();
            w.handle_unsubscribe(UnsubscribeCmd { connection_id: conn, ending, reply });
            let left = w.snapshot.load().bindings.iter().map(|b| b.subscription_id.0).collect();
            (left, w.bindings.len())
        };
        let of = |consumer, only: Option<u32>| Ending {
            consumer_id: ConsumerId(consumer),
            only: only.map(SubscriptionId),
        };
        let stranger = ConnectionId(connection_id.0 + 1);
        assert_eq!(end(&mut w, stranger, vec![of(1, Some(1)), of(1, None)]), (vec![1, 2, 4], 3));
        let some = vec![of(1, Some(4)), of(1, Some(4)), of(9, Some(2)), of(1, Some(1))];
        assert_eq!(end(&mut w, connection_id, some), (vec![2], 1));
        assert_eq!(end(&mut w, connection_id, vec![of(1, None)]), (vec![], 0));
    }
}
