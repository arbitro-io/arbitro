//! Acks and nacks.

use arbitro_engine_v2::command::{AckEntry, Command};
use arbitro_engine_v2::types::{ConnectionId, ConsumerId};

use crate::shard::command::{AckCmd, AckReply, NackCmd, NackReply};
use crate::shard::deliveries::After;
use crate::shard::worker::CommandWorker;

impl CommandWorker {
    pub(super) fn handle_ack(&mut self, cmd: AckCmd) {
        crate::lifecycle_trace!("a10_acker_enter", 0, cmd.entries.len() as u64, "shard");
        let conn = ConnectionId(cmd.conn_id);
        let count = cmd.entries.len() as u32;
        if !self.connection_owns(conn, cmd.consumer_id, &cmd.entries) {
            let _ = cmd.reply.send(AckReply { accepted: 0, rejected: count });
            return;
        }
        self.drain_notifications();
        if self.ack_deletes(cmd.consumer_id) {
            self.tombstone_held(conn, &cmd);
        }
        let acked = self.engine.execute(&Command::Ack {
            conn_id: conn,
            consumer_id: cmd.consumer_id,
            entries: &cmd.entries,
        });
        crate::lifecycle_trace!("a12_engine_ack_done", 0, count as u64, "shard");
        if !self.nack_counts.is_empty() {
            for released in &acked.released {
                self.nack_counts.remove(&(released.consumer_id, released.seq));
            }
        }
        self.apply(&acked, After::Acked);
        let _ = cmd.reply.send(AckReply { accepted: count, rejected: 0 });
        crate::lifecycle_trace!("a14_acker_reply_sent", 0, 0, "shard");
    }

    pub(super) fn handle_nack(&mut self, mut cmd: NackCmd) {
        let conn = ConnectionId(cmd.conn_id);
        let named = cmd.entries.len() as u32;
        // Only what this connection holds: anything else would cost a timer
        // or a counter that nothing ever takes back.
        self.drain_notifications();
        cmd.entries.retain(|e| self.holds(conn, cmd.consumer_id, e));
        let requeued = cmd.entries.len() as u32;
        if requeued > 0 {
            self.count_nacks(&cmd);
            let nacked = self.engine.execute(&Command::Nack {
                conn_id: conn,
                consumer_id: cmd.consumer_id,
                entries: &cmd.entries,
            });
            let after = match cmd.delay_ms {
                0 => After::GiveAgain,
                delay_ms => After::GiveLater {
                    at_ms: self.now_ms() + u64::from(delay_ms),
                },
            };
            self.apply(&nacked, after);
        }
        let not_found = named - requeued;
        let _ = cmd.reply.send(NackReply { requeued, not_found });
    }

    /// Ack, and delete the message for everybody.
    pub(super) fn handle_ack_term(&mut self, cmd: AckCmd) {
        self.drain_notifications();
        self.tombstone_held(ConnectionId(cmd.conn_id), &cmd);
        self.handle_ack(cmd);
    }

    /// May `conn` release these entries of the consumer?
    ///
    /// An entry that names its subscription is looked up by `(connection,
    /// subscription)`: the id is written by the client, so the connection has
    /// to be in the key. One that is not its own refuses them all. Entries
    /// that name none (`AckBatchReq`, nacks) go by the consumer.
    #[inline]
    fn connection_owns(
        &self,
        conn: ConnectionId,
        consumer_id: ConsumerId,
        entries: &[AckEntry],
    ) -> bool {
        let catalog = &self.engine.ctx().catalog;
        let mut named = entries.iter().filter(|e| e.sub_id != 0).peekable();
        if named.peek().is_none() {
            return catalog.connection_owns_consumer(conn, consumer_id);
        }
        named.all(|e| {
            catalog
                .binding_for_subscription(conn, e.sub_id)
                .is_some_and(|b| b.consumer_id == consumer_id)
        })
    }

    /// Is this message in flight on a binding of `consumer` that `conn` has?
    fn holds(&self, conn: ConnectionId, consumer: ConsumerId, entry: &AckEntry) -> bool {
        let catalog = &self.engine.ctx().catalog;
        if entry.sub_id != 0 {
            return catalog
                .binding_for_subscription(conn, entry.sub_id)
                .is_some_and(|b| b.consumer_id == consumer && b.is_pending(entry.seq));
        }
        catalog
            .bindings_for_consumer(consumer)
            .iter()
            .filter_map(|id| catalog.binding(*id))
            .any(|b| b.connection_id == conn && b.is_pending(entry.seq))
    }

    /// Only what `conn` holds may be deleted, or any client could delete
    /// anything.
    fn tombstone_held(&mut self, conn: ConnectionId, cmd: &AckCmd) {
        let held = |e: &&AckEntry| self.holds(conn, cmd.consumer_id, e);
        let seqs: Vec<u64> = cmd.entries.iter().filter(held).map(|e| e.seq).collect();
        self.store.lock().tombstone(&seqs);
    }

    /// There is no dead letter queue in the broker yet. Past `max_nack` a
    /// message is given again all the same: dropping it would lose it.
    fn count_nacks(&mut self, cmd: &NackCmd) {
        let max_nack = self.engine.consumer(cmd.consumer_id).map_or(0, |c| c.max_nack);
        if max_nack == 0 {
            return;
        }
        for entry in &cmd.entries {
            let key = (cmd.consumer_id, entry.seq);
            let count = self.nack_counts.entry(key).or_insert(0);
            *count += 1;
            if *count > max_nack {
                self.nack_counts.remove(&key);
                tracing::warn!(
                    consumer_id = cmd.consumer_id.0,
                    seq = entry.seq,
                    max_nack,
                    "max_nack exceeded, delivering again: the broker has no dead letter queue"
                );
            }
        }
    }
}
