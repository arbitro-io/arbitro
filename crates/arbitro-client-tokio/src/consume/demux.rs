//! Deliver / batch-deliver frame demux.
//!
//! Called synchronously from the reader task — no allocation on the
//! single-frame path (the subject copy into `Box<[u8]>` is unavoidable).
//!
//! ## Wire formats
//!
//! The server uses two different 16-byte header formats:
//!
//! **RepBatch** (batch delivery from the accumulator) — **Envelope** format:
//! ```text
//! [16B Envelope]   action | flags | rsv | stream_id(4B) | msg_len(4B) | env_seq(4B)
//! [4B  RepBatchFixed]  count(u16) | pad(u16)
//! [N × entry]
//!   [4B consumer_id][8B seq][2B subj_len][2B reply_len][4B data_len][4B sub_id]
//!   [subj_len bytes subject]
//!   [reply_len bytes reply_to]
//!   [payload …]
//! ```
//!
//! **Deliver** (single delivery, v2 proto path) — **v2 Header** format:
//! ```text
//! [16B Header]     action | flags | entry_flags | msg_len(4B) | seq(8B)
//! [12B DeliverBody]  consumer_id(4B) | subscription_id(4B) | subject_len(2B) | pad(2B)
//! [subject_len bytes subject][payload …]
//! ```

use bytes::Bytes;
use zerocopy::FromBytes;

// RepBatch uses the server's internal wire types (Envelope + DeliveryEntryHeader).
use arbitro_proto::wire::{
    DeliveryEntryHeader, RepBatchFixed, DELIVERY_ENTRY_HEADER_SIZE, REP_BATCH_FIXED_SIZE,
};
// Single Deliver still uses v2 egress types.
use arbitro_proto::v2::egress::{DeliverBody, DELIVER_BODY_FIXED};
use arbitro_proto::v2::header::{Header, HEADER_SIZE};

use std::sync::atomic::Ordering::Relaxed;
use std::sync::Arc;

use arbitro_proto::error::ProtoError;

use crate::consume::message::{AckCmd, Message};
use crate::error::ClientError;
use crate::state::backlog::Mark;
use crate::state::subscriptions::Routes;
use crate::state::Inner;

/// Envelope size is the same as HEADER_SIZE (16B), but the field layout differs.
const ENVELOPE_SIZE: usize = HEADER_SIZE;

/// Dispatch a single `Deliver` frame to its subscriber channel. Returns
/// whether it is time to look at the backlog.
///
/// Frame layout: `[Header 16B][DeliverBody 12B][subject subject_len B][payload …]`
pub(crate) fn dispatch_deliver(frame: &Bytes, inner: &Arc<Inner>) -> Result<bool, ClientError> {
    let (hdr, rest) = Header::ref_from_prefix(frame).map_err(|_| MALFORMED)?;
    let (body, _) = DeliverBody::ref_from_prefix(rest).map_err(|_| MALFORMED)?;

    let subject_at = HEADER_SIZE + DELIVER_BODY_FIXED;
    let payload_at = subject_at + body.subject_len.get() as usize;
    if frame.len() < payload_at {
        return Err(MALFORMED);
    }

    let mut batch = Dispatch::new(inner);
    batch.deliver(Entry {
        sub_id: body.subscription_id.get(),
        consumer_id: body.consumer_id.get(),
        seq: hdr.seq.get(),
        subject: frame.slice(subject_at..payload_at),
        reply_to: Bytes::new(), // single Deliver carries no reply_to
        payload: frame.slice(payload_at..),
    });
    Ok(batch.finish())
}

const MALFORMED: ClientError = ClientError::Proto(ProtoError::InvalidLength);

/// One delivered entry, cut out of its frame.
struct Entry {
    sub_id: u32,
    consumer_id: u32,
    seq: u64,
    subject: Bytes,
    reply_to: Bytes,
    payload: Bytes,
}

/// One frame being handed out: the routing table held still, and what the
/// frame put into the queues so far.
struct Dispatch<'a> {
    inner: &'a Arc<Inner>,
    routes: Routes<'a>,
    messages: u64,
    bytes: usize,
    full: bool,
}

impl<'a> Dispatch<'a> {
    fn new(inner: &'a Arc<Inner>) -> Self {
        Self {
            inner,
            routes: inner.subscriptions.routes(),
            messages: 0,
            bytes: 0,
            full: false,
        }
    }

    /// Route one entry and hand it to every subscription it belongs to.
    ///
    /// The dedup probe runs ONCE, before the fan-out. Per subscription it
    /// would let the first sibling mark the seq and the rest discard the
    /// message as a duplicate — the slot is keyed `(stream, consumer)`, not
    /// per subscription.
    #[inline]
    fn deliver(&mut self, e: Entry) {
        // Unknown subscription: its handle was dropped. The broker requeues
        // the message when it retires the binding.
        let Some(route) = self.routes.get(e.sub_id) else {
            return;
        };

        let dedup = &route.consumer.dedup;
        if dedup.as_ref().is_some_and(|slot| slot.seen(e.seq)) {
            self.inner.metrics.dedup_hits.fetch_add(1, Relaxed);
            self.inner.ack(AckCmd {
                seq: e.seq,
                consumer_id: e.consumer_id,
                sub_id: e.sub_id,
            });
            return;
        }

        for sub in route.targets(&e.subject) {
            let sent = sub.send(Message::new(
                e.seq,
                e.consumer_id,
                route.consumer.stream_id,
                sub.id(),
                // Siblings share one slice of the frame. The frame is pinned
                // by the payload anyway, so a copy per sibling bought nothing.
                e.subject.clone(),
                e.reply_to.clone(),
                e.payload.clone(),
                Arc::clone(self.inner),
                dedup.clone(),
            ));
            // `None`: the application dropped its end a moment ago.
            if let Some(sent) = sent {
                self.messages += 1;
                self.bytes += sent.bytes;
                self.full |= sent.full;
            }
        }
    }

    /// Count the frame. `true` when some queue has enough, or together they
    /// hold a lot: the reader should ask whether to go on.
    fn finish(self) -> bool {
        self.inner
            .metrics
            .deliveries_received
            .fetch_add(self.messages, Relaxed);
        self.inner.backlog.add(self.bytes);
        self.full || self.inner.backlog.over_half(Mark::High)
    }
}

/// Dispatch a batch-deliver frame (action = `RepBatch`) to subscriber channels.
///
/// The server sends RepBatch frames using the **Envelope** wire format (not v2 Header):
/// ```text
/// [16B Envelope]       action | flags | rsv | stream_id(4B) | msg_len(4B) | env_seq(4B)
/// [4B  RepBatchFixed]  count(u16) | pad(u16)
/// [N × (24B DeliveryEntryHeader + subject + reply_to + payload)]
///   consumer_id(4B) | seq(8B) | subj_len(2B) | reply_len(2B) | data_len(4B) | sub_id(4B)
/// ```
///
/// Returns whether it is time to look at the backlog. A frame that does not
/// add up is an error, not a shorter batch: its entries are in flight on the
/// broker, and only ending the session gets them delivered again.
pub(crate) fn dispatch_batch_deliver(
    frame: &Bytes,
    inner: &Arc<Inner>,
) -> Result<bool, ClientError> {
    let mut batch = Dispatch::new(inner);
    let parsed = deliver_entries(frame, &mut batch);
    // Counted either way: what was handed out before the bad entry is out.
    let look = batch.finish();
    parsed.map(|()| look)
}

fn deliver_entries(frame: &Bytes, batch: &mut Dispatch<'_>) -> Result<(), ClientError> {
    // The Envelope (16B) precedes the batch header.
    let head = frame.get(ENVELOPE_SIZE..).ok_or(MALFORMED)?;
    let (batch_hdr, _) = RepBatchFixed::ref_from_prefix(head).map_err(|_| MALFORMED)?;

    let mut off = ENVELOPE_SIZE + REP_BATCH_FIXED_SIZE; // start of first entry
    for _ in 0..batch_hdr.count.get() {
        let head = frame.get(off..).ok_or(MALFORMED)?;
        let (entry, _) = DeliveryEntryHeader::ref_from_prefix(head).map_err(|_| MALFORMED)?;
        off += DELIVERY_ENTRY_HEADER_SIZE;

        let reply_at = off + entry.subj_len.get() as usize;
        let payload_at = reply_at + entry.reply_len.get() as usize;
        let end = off + entry.data_len.get() as usize;
        // Validated before slicing: a slice past the frame panics the reader.
        if frame.len() < end || payload_at > end {
            return Err(MALFORMED);
        }
        batch.deliver(Entry {
            sub_id: entry.sub_id.get(),
            consumer_id: entry.consumer_id.get(),
            seq: entry.seq.get(),
            subject: frame.slice(off..reply_at),
            reply_to: frame.slice(reply_at..payload_at),
            payload: frame.slice(payload_at..end),
        });
        off = end;
    }
    Ok(())
}
