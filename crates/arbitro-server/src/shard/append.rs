//! The one way a client's message gets into a stream: within the stream's
//! quota, counted, and with the drain woken.

use std::sync::atomic::Ordering;

use arbitro_common::name_registry::StreamQuota;
use arbitro_engine_v2::types::StreamId;
use arbitro_proto::config::DiscardPolicy;
use arbitro_store::{EntryRef, Keep, Store, StoreError, StreamUsage};

use crate::shard::router::ShardRouter;

impl ShardRouter {
    /// Store `entries`, all or none. Returns the first seq.
    #[inline]
    pub fn append(
        &self,
        stream: StreamId,
        quota: &StreamQuota,
        entries: &[EntryRef<'_>],
    ) -> Result<u64, StoreError> {
        self.store_within(stream, quota, entries, check_quota)
    }

    /// Store what was accepted earlier, however full the stream is by now.
    pub fn append_accepted(
        &self,
        stream: StreamId,
        entry: EntryRef<'_>,
    ) -> Result<u64, StoreError> {
        let quota = self.names().stream_quota(stream).unwrap_or_default();
        self.store_within(stream, &quota, &[entry], |_, _, _| Ok(()))
    }

    /// Whether `append` would take `entry` now.
    pub fn check_append(
        &self,
        stream: StreamId,
        quota: &StreamQuota,
        entry: &EntryRef<'_>,
    ) -> Result<(), StoreError> {
        let store = self.store_for(stream).lock();
        store.check(entry)?;
        check_quota(quota, store.stream_usage(stream.raw()), std::slice::from_ref(entry))
    }

    /// One lock for the check and the append: two publishers cannot both take
    /// the last place.
    #[inline]
    fn store_within(
        &self,
        stream: StreamId,
        quota: &StreamQuota,
        entries: &[EntryRef<'_>],
        check: impl FnOnce(&StreamQuota, StreamUsage, &[EntryRef<'_>]) -> Result<(), StoreError>,
    ) -> Result<u64, StoreError> {
        // F7: one relaxed load instead of a `SystemTime::now()` syscall.
        let now_ms = self.now_ms();
        let shard = self.of(stream);
        let mut store = shard.store.lock();
        if quota.is_limited() {
            check(quota, store.stream_usage(stream.raw()), entries)?;
        }
        let first_seq = store.append_batch(entries, now_ms)?;
        let count = entries.len() as u64;
        if quota.is_limited() && quota.discard != DiscardPolicy::New as u8 {
            make_room(&mut **store, stream, quota, count);
        }
        shard.published.fetch_add(count, Ordering::Relaxed);
        drop(store);
        shard.gate.release();
        Ok(first_seq)
    }
}

/// `DiscardPolicy::New` refuses what does not fit. `Old` makes room for it,
/// but no room is enough for a message above `max_bytes` on its own.
fn check_quota(
    quota: &StreamQuota,
    usage: StreamUsage,
    entries: &[EntryRef<'_>],
) -> Result<(), StoreError> {
    let size = |e: &EntryRef<'_>| (e.subject.len() + e.payload.len()) as u64;
    let fits = if quota.discard == DiscardPolicy::New as u8 {
        let messages = usage.messages + entries.len() as u64;
        let bytes = usage.bytes + entries.iter().map(size).sum::<u64>();
        (quota.max_msgs == 0 || messages <= quota.max_msgs)
            && (quota.max_bytes == 0 || bytes <= quota.max_bytes)
    } else {
        quota.max_bytes == 0 || entries.iter().all(|e| size(e) <= quota.max_bytes)
    };
    fits.then_some(()).ok_or(StoreError::Full)
}

/// Drop the oldest messages of a stream over its quota. A little more than
/// was added, so that an excess shrinks; retention takes a large one.
fn make_room(store: &mut dyn Store, stream: StreamId, quota: &StreamQuota, added: u64) {
    const EXTRA: u64 = 16;
    let keep = Keep {
        max_msgs: quota.max_msgs,
        max_bytes: quota.max_bytes,
        ..Keep::default()
    };
    store.trim_stream(stream.raw(), &keep, added + EXTRA);
}
