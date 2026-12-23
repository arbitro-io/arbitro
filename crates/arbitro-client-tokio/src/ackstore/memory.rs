//! In-memory-only [`Store`] — no persistence, no recovery. The correct choice
//! when restart-durability isn't required (the broker redelivers unacked
//! messages on reconnect anyway) and the fast baseline for benchmarking the
//! WAL. Same `(stream, consumer, seq)` identity + bounds-gate hot path.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{SystemTime, UNIX_EPOCH};

use super::live_set::{Bounds, LiveSet};
use super::store::{Metrics, SlotInfo, SlotRef, Store, StoreError};

const MAX_NAME_LEN: usize = 65535;

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

#[derive(Default)]
struct Counters {
    recorded: AtomicU64,
    confirmed: AtomicU64,
    registered: AtomicU64,
    tombstoned: AtomicU64,
}

pub struct MemoryStore {
    cap: usize,
    by_name: RwLock<HashMap<String, Arc<MemSlot>>>,
    next_id: AtomicU32,
    counters: Arc<Counters>,
}

impl std::fmt::Debug for MemoryStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MemoryStore")
            .field("cap", &self.cap)
            .finish_non_exhaustive()
    }
}

struct MemSlot {
    slot_id: u32,
    stream: String,
    consumer: String,
    registered_at: SystemTime,
    counters: Arc<Counters>,
    bounds: Bounds,
    live: Mutex<LiveSet>,
}

impl MemoryStore {
    /// `cap` bounds each slot's live set (FIFO eviction); `0` uses 1_000_000.
    pub fn new(cap: usize) -> Self {
        Self {
            cap: if cap == 0 { 1_000_000 } else { cap },
            by_name: RwLock::new(HashMap::new()),
            next_id: AtomicU32::new(0),
            counters: Arc::new(Counters::default()),
        }
    }
}

fn slot_key(stream: &str, consumer: &str) -> String {
    format!("{stream}\u{0}{consumer}")
}

impl Store for MemoryStore {
    fn slot(&self, stream: &str, consumer: &str) -> Result<Arc<dyn SlotRef>, StoreError> {
        if stream.len() > MAX_NAME_LEN || consumer.len() > MAX_NAME_LEN {
            return Err(StoreError::NameTooLong);
        }
        let key = slot_key(stream, consumer);
        if let Some(s) = self.by_name.read().unwrap().get(&key) {
            return Ok(s.clone() as Arc<dyn SlotRef>);
        }
        let mut w = self.by_name.write().unwrap();
        if let Some(s) = w.get(&key) {
            return Ok(s.clone() as Arc<dyn SlotRef>);
        }
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        if id == u32::MAX {
            return Err(StoreError::SlotOverflow);
        }
        let slot = Arc::new(MemSlot {
            slot_id: id,
            stream: stream.to_string(),
            consumer: consumer.to_string(),
            registered_at: SystemTime::now(),
            counters: self.counters.clone(),
            bounds: Bounds::default(),
            live: Mutex::new(LiveSet::new(self.cap)),
        });
        w.insert(key, slot.clone());
        self.counters.registered.fetch_add(1, Ordering::Relaxed);
        Ok(slot as Arc<dyn SlotRef>)
    }

    fn sync(&self) -> Result<(), StoreError> {
        Ok(())
    }
    fn restore(&self) -> Result<(), StoreError> {
        Ok(())
    }
    fn close(&self) -> Result<(), StoreError> {
        Ok(())
    }

    fn list_slots(&self) -> Vec<SlotInfo> {
        let mut out: Vec<SlotInfo> = self
            .by_name
            .read()
            .unwrap()
            .values()
            .map(|s| s.info())
            .collect();
        out.sort_by_key(|i| i.slot_id);
        out
    }

    fn slot_info(&self, stream: &str, consumer: &str) -> Option<SlotInfo> {
        self.by_name
            .read()
            .unwrap()
            .get(&slot_key(stream, consumer))
            .map(|s| s.info())
    }

    fn delete_slot(&self, stream: &str, consumer: &str) -> Result<(), StoreError> {
        let key = slot_key(stream, consumer);
        let slot = self.by_name.write().unwrap().remove(&key);
        match slot {
            None => Err(StoreError::UnknownSlot),
            Some(s) => {
                s.live.lock().unwrap().delete();
                s.bounds.clear();
                self.counters.tombstoned.fetch_add(1, Ordering::Relaxed);
                Ok(())
            }
        }
    }

    fn metrics(&self) -> Metrics {
        let by = self.by_name.read().unwrap();
        let mut live = 0u64;
        for s in by.values() {
            live += s.live.lock().unwrap().len() as u64;
        }
        Metrics {
            slots: by.len(),
            live_entries: live,
            recorded: self.counters.recorded.load(Ordering::Relaxed),
            confirmed: self.counters.confirmed.load(Ordering::Relaxed),
            registered: self.counters.registered.load(Ordering::Relaxed),
            tombstoned: self.counters.tombstoned.load(Ordering::Relaxed),
            ..Default::default()
        }
    }
}

impl SlotRef for MemSlot {
    fn fresh(&self, seq: u64) -> bool {
        self.bounds.fresh(seq)
    }

    fn seen(&self, seq: u64) -> bool {
        !self.bounds.fresh(seq) && self.live.lock().unwrap().contains(seq)
    }

    fn record(&self, seq: u64) -> Result<(), StoreError> {
        self.check_record(seq).map(|_| ())
    }

    fn check_record(&self, seq: u64) -> Result<bool, StoreError> {
        let mut live = self.live.lock().unwrap();
        if live.deleted {
            return Ok(true);
        }
        if !live.insert(seq, now_ms) {
            return Ok(false);
        }
        self.bounds.include(seq);
        self.counters.recorded.fetch_add(1, Ordering::Relaxed);
        Ok(true)
    }

    fn confirm(&self, seq: u64) -> Result<(), StoreError> {
        if self.live.lock().unwrap().remove(seq) {
            self.counters.confirmed.fetch_add(1, Ordering::Relaxed);
        }
        Ok(())
    }

    fn confirm_up_to(&self, cursor: u64) -> Result<usize, StoreError> {
        let mut live = self.live.lock().unwrap();
        let removed = live.retain(|seq, _| seq > cursor);
        if removed > 0 {
            self.bounds.shrink_to(&live);
            self.counters
                .confirmed
                .fetch_add(removed as u64, Ordering::Relaxed);
        }
        Ok(removed)
    }

    fn info(&self) -> SlotInfo {
        let live = self.live.lock().unwrap();
        let (min_seq, max_seq) = live.bounds();
        SlotInfo {
            slot_id: self.slot_id,
            stream: self.stream.clone(),
            consumer: self.consumer.clone(),
            live: live.len(),
            min_seq,
            max_seq,
            oldest_ts_ms: live.oldest_ts_ms() as u64,
            registered_at: self.registered_at,
        }
    }
}
