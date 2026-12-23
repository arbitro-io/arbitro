//! Streams, consumers and their messages: what is created, deleted and asked.

use crate::shard::command::*;
use crate::shard::deliveries::After;
use crate::shard::subscriptions::addressee;
use crate::shard::worker::{CommandWorker, StreamRetention};

impl CommandWorker {
    // ── Streams ─────────────────────────────────────────────────────────

    pub(super) fn handle_create_stream(&mut self, cmd: CreateStreamCmd) {
        let stream_id = cmd.config.id;
        let mut ok = self.engine.create_stream(cmd.config).is_ok();
        if ok {
            // Asking for a stream again changes its limits, never its birth
            // seq, which would hide the messages it already has.
            let existing = self.stream_retention.get(&stream_id).map(|r| r.created_at_seq);
            let created_at_seq = match existing {
                Some(seq) => seq,
                None if self.replay_mode => 0,
                None => self.store.lock().info().last_seq + 1,
            };
            let retention = StreamRetention {
                max_age_ms: cmd.limits.max_age_ms,
                policy: cmd.limits.retention,
                created_at_seq,
            };
            self.stream_retention.insert(stream_id, retention);
            self.outbox.snapshot_due();
            self.tell_drain();
            ok = existing.is_some() || self.save_stream_lifecycle();
        }
        let _ = cmd.reply.send(ok);
    }

    pub(super) fn handle_delete_stream(&mut self, cmd: DeleteStreamCmd) {
        let events = self.engine.delete_stream(cmd.stream_id);
        self.apply(&events, After::GiveAgain);
        self.stream_retention.remove(&cmd.stream_id);
        self.idempotency.write().remove(&cmd.stream_id.raw());
        if cmd.purge_disk {
            self.store.lock().tombstone_stream(cmd.stream_id.raw());
            self.sweep_soon();
        }
        self.outbox.snapshot_due();
        self.tell_drain();
        // Left in the file it does no harm: it is only read for streams there are.
        self.save_stream_lifecycle();
        let _ = cmd.reply.send(true);
    }

    pub(super) fn handle_purge_stream(&mut self, cmd: PurgeStreamCmd) {
        // Never `Store::purge()`: the shard holds other streams too.
        let deleted = self.store.lock().tombstone_stream(cmd.stream_id.0);
        self.sweep_soon();
        let _ = cmd.reply.send(deleted);
    }

    pub(super) fn handle_drain_subject(&mut self, cmd: DrainSubjectCmd) {
        let deleted = self.store.lock().drain(cmd.stream_id.0, &cmd.subject);
        let _ = cmd.reply.send(deleted);
    }

    pub(super) fn handle_delete_message(&mut self, cmd: DeleteMessageCmd) {
        let mut store = self.store.lock();
        let mut in_stream = false;
        let _ = store.get(cmd.seq, &mut |e| in_stream = e.stream_id == cmd.stream_id.0);
        let found = in_stream && store.tombstone_at(cmd.seq);
        let _ = cmd.reply.send(found);
    }

    pub(super) fn handle_list_streams(&mut self, cmd: ListStreamsCmd) {
        let streams = self.engine.list_streams();
        let streams = streams.into_iter().map(|(id, name)| (id.raw(), name)).collect();
        let _ = cmd.reply.send(ListStreamsReply { streams });
    }

    // ── Consumers ───────────────────────────────────────────────────────

    pub(super) fn handle_create_consumer(&mut self, cmd: CreateConsumerCmd) {
        let stream_id = cmd.config.stream_id;
        // Read before the consumer exists: a message published meanwhile is
        // then one too many for a `New` consumer, never one it does not get.
        let journal_tail = self.store.lock().info().last_seq;
        let code = match self.engine.create_consumer(cmd.config) {
            Ok(true) => {
                for (pattern, limit) in &cmd.max_subject_inflights {
                    let set = self.engine.set_max_subject_inflight(stream_id, pattern, *limit);
                    if let Err(e) = set {
                        let stream_id = stream_id.0;
                        tracing::error!(stream_id, limit, error = %e, "a subject limit is not kept");
                    }
                }
                1
            }
            Ok(false) => 0,
            Err(_) => 2,
        };
        let _ = cmd.reply.send(CreateConsumerReply { code, journal_tail });
    }

    pub(super) fn handle_delete_consumer(&mut self, cmd: DeleteConsumerCmd) {
        let events = self.engine.delete_consumer(cmd.consumer_id);
        self.apply(&events, After::GiveAgain);
        // At once: a crash now must not find the group's progress gone.
        self.save_progress();
        self.tell_drain();
        let _ = cmd.reply.send(true);
    }

    pub(super) fn handle_pause_consumer(&mut self, cmd: PauseConsumerCmd) {
        let ok = self.engine.pause_consumer(cmd.consumer_id);
        if ok {
            self.counters.set_paused(cmd.consumer_id.0, true);
        }
        let _ = cmd.reply.send(ok);
    }

    pub(super) fn handle_resume_consumer(&mut self, cmd: ResumeConsumerCmd) {
        let ok = self.engine.resume_consumer(cmd.consumer_id);
        if ok {
            self.counters.set_paused(cmd.consumer_id.0, false);
            self.gate.release();
        }
        let _ = cmd.reply.send(ok);
    }

    pub(super) fn handle_list_consumers(&mut self, cmd: ListConsumersCmd) {
        let consumers = self.engine.list_consumers().into_iter();
        let consumers = consumers.map(|(id, stream, queue, paused)| (id.0, stream.raw(), queue.0, paused));
        let _ = cmd.reply.send(ListConsumersReply {
            consumers: consumers.collect(),
        });
    }

    pub(super) fn handle_consumer_states(&mut self, cmd: ConsumerStatesCmd) {
        let _ = cmd.reply.send(self.engine.consumer_states_snapshot());
    }

    pub(super) fn handle_consumer_pending(&mut self, cmd: ConsumerPendingCmd) {
        let count = self.engine.consumer_inflight(cmd.consumer_id) as u64;
        let _ = cmd.reply.send(count);
    }

    pub(super) fn handle_consumer_cursor(&mut self, cmd: ConsumerCursorCmd) {
        self.drain_notifications();
        let queue = self.engine.consumer(cmd.consumer_id).map(|c| c.queue_id);
        let cursor = queue.map_or(0, |queue| {
            let addressee = addressee(queue, cmd.consumer_id);
            self.recall(addressee);
            self.ledger.cursor(addressee)
        });
        let _ = cmd.reply.send(cursor);
    }
}
