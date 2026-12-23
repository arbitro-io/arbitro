//! Connections and what they are subscribed to.

use std::sync::atomic::AtomicBool;
use std::sync::Arc;

use arbitro_common::{progress, Progress};
use arbitro_engine_v2::error::ErrorCode;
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
        let reply = cmd.reply;
        let asked = Asked {
            connection_id: cmd.connection_id,
            consumer_id: cmd.consumer_config.id,
            subscription_id: cmd.subscription_config.id,
            filters: filters(cmd.subscription_config.filters.clone()),
            origin: first_allowed(cmd.deliver_policy, cmd.start_seq),
        };
        let known = self.engine.create_stream(cmd.stream_config).is_ok()
            // One created with other settings is still that consumer.
            && match self.engine.create_consumer(cmd.consumer_config) {
                Ok(_) => true,
                Err(e) => e.code() == ErrorCode::ConsumerConfigMismatch,
            }
            && self.engine.create_subscription(cmd.subscription_config).is_ok();
        let subscribed = known && self.bind(asked);
        self.tell_drain();
        let _ = reply.send(subscribed);
    }

    /// `false`: the connection or the consumer is gone.
    fn bind(&mut self, asked: Asked) -> bool {
        let conn = asked.connection_id.0;
        let failed = self.registry.get_write_failed(conn);
        // First of all: a binding without a connection would never be retired.
        let writer = self.registry.get_write_tx(conn).zip(failed);
        writer.is_some_and(|(tx, failed)| self.attach(asked, tx, failed))
    }

    pub(super) fn attach(
        &mut self,
        asked: Asked,
        write_tx: mpsc::Sender<Bytes>,
        write_failed: Arc<AtomicBool>,
    ) -> bool {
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
            write_failed,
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
        let ends = |b: &&ActiveBinding| {
            b.consumer_id == cmd.consumer_id
                && b.connection_id == cmd.connection_id
                && cmd.only.is_none_or(|id| b.subscription_id == id)
        };
        let ending: Vec<_> = self.bindings.iter().filter(ends).map(|b| b.binding_id).collect();
        self.drain_notifications();
        for binding in ending {
            let events = self.engine.unsubscribe(binding);
            self.apply(&events, After::GiveAgain);
        }
        self.tell_drain();
        let _ = cmd.reply.send(true);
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
