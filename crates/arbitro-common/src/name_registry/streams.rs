//! Streams: their ids, their filters and what a publish goes by.

use arbitro_engine_v2::types::StreamId;

use super::{slot, Inner, NameRegistry, PublishRules, StreamQuota};

impl Inner {
    /// The stream `wire_id` names. An error is the sentinel to answer with.
    fn known_stream(&self, wire_id: u32, name: &[u8]) -> Result<Option<StreamId>, StreamId> {
        let Some(&id) = self.hot.streams_by_wire.get(&wire_id) else {
            return Ok(None);
        };
        match self.stream_names.get(&wire_id) {
            Some(known) if known != name => Err(StreamId(NameRegistry::STREAM_COLLISION_SENTINEL)),
            _ => Ok(Some(id)),
        }
    }

    fn add_stream(&mut self, wire_id: u32, name: &[u8]) -> (StreamId, bool) {
        let Ok((id, _)) = self.stream_pool.alloc() else {
            return (StreamId(NameRegistry::STREAM_SLOT_FULL_SENTINEL), false);
        };
        self.hot.streams_by_wire.insert(wire_id, StreamId(id));
        *slot(&mut self.hot.wire_ids, id) = wire_id;
        self.stream_names.insert(wire_id, name.to_vec());
        (StreamId(id), true)
    }
}

impl NameRegistry {
    /// Instead of an id: `MAX_SLOT_COUNT` streams are there already.
    pub const STREAM_SLOT_FULL_SENTINEL: u32 = u32::MAX;
    /// Instead of an id: a stream of another name has the same hash.
    pub const STREAM_COLLISION_SENTINEL: u32 = u32::MAX - 1;

    /// The id of a stream, or one of the sentinels, and whether it is new.
    pub fn get_or_create_stream_named(&self, wire_id: u32, name: &[u8]) -> (StreamId, bool) {
        self.with_inner_swap(|g| match g.known_stream(wire_id, name) {
            Ok(Some(id)) | Err(id) => (id, false),
            Ok(None) => g.add_stream(wire_id, name),
        })
    }

    /// The same, if its filter goes with those of the other streams (`check`),
    /// or is the one it has (`recheck`).
    ///
    /// Under one lock: of two streams that overlap, only one can get in.
    pub fn get_or_create_stream_checked<E>(
        &self,
        wire_id: u32,
        name: &[u8],
        filter: &[u8],
        check: impl FnOnce(&[u8], &[&[u8]]) -> Result<(), E>,
        recheck: impl FnOnce(&[u8], &[u8]) -> Result<(), E>,
    ) -> Result<(StreamId, bool), E> {
        self.with_inner_swap(|g| {
            let known = match g.known_stream(wire_id, name) {
                Err(sentinel) => return Ok((sentinel, false)),
                Ok(known) => known,
            };
            if let Some(id) = known {
                let held = g.stream_filters.get(id.0 as usize).map_or(&b""[..], Vec::as_slice);
                recheck(filter, held)?;
                return Ok((id, false));
            }
            // That of a stream that is gone is empty.
            let claimed = g.stream_filters.iter().map(Vec::as_slice);
            let claimed: Vec<&[u8]> = claimed.filter(|f| !f.is_empty()).collect();
            check(filter, &claimed)?;
            let (id, new) = g.add_stream(wire_id, name);
            if new {
                *slot(&mut g.stream_filters, id.0) = filter.to_vec();
            }
            Ok((id, new))
        })
    }

    /// For the replay, which takes the streams as they were accepted.
    pub fn set_stream_filter(&self, id: StreamId, filter: &[u8]) {
        *slot(&mut self.inner.lock().stream_filters, id.0) = filter.to_vec();
    }

    /// Empty = it has none.
    pub fn stream_filter(&self, id: StreamId) -> Vec<u8> {
        let g = self.inner.lock();
        g.stream_filters.get(id.0 as usize).cloned().unwrap_or_default()
    }

    /// What publishers go by, all at once: every change copies the snapshot.
    /// `window_ms` is cut to `MAX_IDEMPOTENCY_WINDOW_MS`.
    pub fn set_stream_settings(
        &self,
        id: StreamId,
        window_ms: u32,
        replicas: u8,
        quota: StreamQuota,
    ) {
        self.with_inner_swap(|g| {
            let window_ms = window_ms.min(Self::MAX_IDEMPOTENCY_WINDOW_MS);
            *slot(&mut g.hot.windows_ms, id.0) = window_ms;
            *slot(&mut g.hot.replicas, id.0) = replicas;
            *slot(&mut g.hot.quotas, id.0) = quota;
        });
    }

    /// Its id goes to the next stream.
    pub fn remove_stream(&self, wire_id: u32) -> Option<StreamId> {
        self.with_inner_swap(|g| {
            let id = g.hot.streams_by_wire.remove(&wire_id)?;
            g.stream_names.remove(&wire_id);
            *slot(&mut g.hot.wire_ids, id.0) = 0;
            *slot(&mut g.hot.windows_ms, id.0) = 0;
            *slot(&mut g.hot.replicas, id.0) = 0;
            *slot(&mut g.hot.quotas, id.0) = StreamQuota::default();
            // Or nobody could ever claim these subjects again.
            slot(&mut g.stream_filters, id.0).clear();
            let _ = g.stream_pool.free(id.0);
            Some(id)
        })
    }

    #[inline]
    pub fn stream_seq(&self, wire_id: u32) -> Option<StreamId> {
        self.hot.load().streams_by_wire.get(&wire_id).copied()
    }

    /// `stream_seq` and the limits of that stream, in one `ArcSwap` load.
    #[inline]
    pub fn publish_rules(&self, wire_id: u32) -> Option<PublishRules> {
        let hot = self.hot.load();
        let stream = *hot.streams_by_wire.get(&wire_id)?;
        let i = stream.0 as usize;
        Some(PublishRules {
            stream,
            window_ms: hot.windows_ms.get(i).copied().unwrap_or(0),
            quota: hot.quotas.get(i).copied().unwrap_or_default(),
        })
    }

    #[inline]
    pub fn stream_wire(&self, id: StreamId) -> Option<u32> {
        let wire_id = self.hot.load().wire_ids.get(id.0 as usize).copied();
        wire_id.filter(|&w| w != 0)
    }

    /// 0 = it does not deduplicate, or is not there.
    #[inline]
    pub fn stream_idempotency_window_ms(&self, id: StreamId) -> u32 {
        self.hot.load().windows_ms.get(id.0 as usize).copied().unwrap_or(0)
    }

    /// 1 = no replication.
    #[inline]
    pub fn stream_replicas(&self, id: StreamId) -> u8 {
        self.hot.load().replicas.get(id.0 as usize).map_or(1, |&n| n.max(1))
    }

    #[inline]
    pub fn stream_quota(&self, id: StreamId) -> Option<StreamQuota> {
        self.hot.load().quotas.get(id.0 as usize).copied()
    }

    pub fn stream_name(&self, id: StreamId) -> Option<Vec<u8>> {
        let wire_id = self.stream_wire(id)?;
        self.inner.lock().stream_names.get(&wire_id).cloned()
    }

    /// For whoever keeps `(id, generation)`: is it still the same stream?
    pub fn is_stream_current(&self, id: StreamId, generation: u32) -> bool {
        self.inner.lock().stream_pool.is_current(id.0, generation)
    }

    /// How often this id was given out. `None` = never.
    pub fn stream_generation(&self, id: StreamId) -> Option<u32> {
        self.inner.lock().stream_pool.generation(id.0)
    }
}
