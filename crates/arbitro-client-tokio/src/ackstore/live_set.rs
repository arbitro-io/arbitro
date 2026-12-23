//! What a slot remembers, in memory. Both stores keep it this way.

use std::collections::hash_map::Entry;
use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};

/// The recorded seqs of one slot, each with when that was, in unix ms.
pub(crate) struct LiveSet {
    cap: usize,
    set: HashMap<u64, i64>,
    /// In the order they were recorded: which one to forget when it is full.
    fifo: VecDeque<u64>,
    /// The slot is gone. Those who still hold it record nothing.
    pub deleted: bool,
}

impl LiveSet {
    pub fn new(cap: usize) -> Self {
        Self::restored(cap, HashMap::new())
    }

    /// With what a log brought back, see [`keep_newest`].
    pub fn restored(cap: usize, set: HashMap<u64, i64>) -> Self {
        let mut live = Self {
            cap,
            set,
            fifo: VecDeque::new(),
            deleted: false,
        };
        live.fifo = live.sorted().into();
        live
    }

    pub fn len(&self) -> usize {
        self.set.len()
    }

    pub fn contains(&self, seq: u64) -> bool {
        self.set.contains_key(&seq)
    }

    /// `false` if it was there already. A full set forgets its oldest one.
    pub fn insert(&mut self, seq: u64, now_ms: impl FnOnce() -> i64) -> bool {
        let Entry::Vacant(place) = self.set.entry(seq) else {
            return false;
        };
        place.insert(now_ms());
        self.fifo.push_back(seq);
        while self.fifo.len() > self.cap {
            if let Some(oldest) = self.fifo.pop_front() {
                self.set.remove(&oldest);
            }
        }
        true
    }

    /// Whether it was there.
    pub fn remove(&mut self, seq: u64) -> bool {
        self.set.remove(&seq).is_some()
    }

    /// Forget all but those that `keep(seq, ts_ms)`. Returns how many went.
    pub fn retain(&mut self, keep: impl Fn(u64, i64) -> bool) -> usize {
        let before = self.set.len();
        self.set.retain(|&seq, ts| keep(seq, *ts));
        let gone = before - self.set.len();
        if gone > 0 {
            self.fifo.retain(|seq| self.set.contains_key(seq));
        }
        gone
    }

    pub fn delete(&mut self) {
        self.deleted = true;
        self.set.clear();
        self.fifo.clear();
    }

    pub fn sorted(&self) -> Vec<u64> {
        let mut seqs: Vec<u64> = self.set.keys().copied().collect();
        seqs.sort_unstable();
        seqs
    }

    /// Smallest and largest seq, 0 when it is empty.
    pub fn bounds(&self) -> (u64, u64) {
        let seqs = || self.set.keys().copied();
        (seqs().min().unwrap_or(0), seqs().max().unwrap_or(0))
    }

    /// Those recorded before `cutoff_ms`.
    pub fn older_than(&self, cutoff_ms: i64) -> Vec<u64> {
        let old = self.set.iter().filter(|(_, &ts)| ts < cutoff_ms);
        old.map(|(&seq, _)| seq).collect()
    }

    /// When the oldest one was recorded, 0 when it is empty.
    pub fn oldest_ts_ms(&self) -> i64 {
        self.set.values().copied().min().unwrap_or(0)
    }
}

/// Cut what a log says down to the `cap` largest seqs. A full set does not
/// write down what it forgets, so the log says more.
pub(crate) fn keep_newest(live: &mut HashMap<u64, i64>, cap: usize) {
    if live.len() > cap {
        let mut seqs: Vec<u64> = live.keys().copied().collect();
        let first_kept = live.len() - cap;
        seqs.select_nth_unstable(first_kept - 1);
        for old in &seqs[..first_kept] {
            live.remove(old);
        }
    }
}

/// What can be said of a seq without the lock of its slot.
#[derive(Default)]
pub(crate) struct Bounds {
    min: AtomicU64,
    max: AtomicU64,
}

impl Bounds {
    pub fn of(live: &LiveSet) -> Self {
        let (min, max) = live.bounds();
        Self {
            min: min.into(),
            max: max.into(),
        }
    }

    /// `true`: it is not recorded. `false`: it has to be looked up.
    #[inline]
    pub fn fresh(&self, seq: u64) -> bool {
        let max = self.max.load(Ordering::Relaxed);
        max == 0 || seq > max || seq < self.min.load(Ordering::Relaxed)
    }

    /// Acks come out of order, so any of them may be the smallest one.
    pub fn include(&self, seq: u64) {
        self.max.fetch_max(seq, Ordering::Relaxed);
        let min = self.min.load(Ordering::Relaxed);
        if min == 0 || seq < min {
            self.min.store(seq, Ordering::Relaxed);
        }
    }

    /// Some were forgotten.
    pub fn shrink_to(&self, live: &LiveSet) {
        self.min.store(live.bounds().0, Ordering::Relaxed);
    }

    pub fn clear(&self) {
        self.min.store(0, Ordering::Relaxed);
        self.max.store(0, Ordering::Relaxed);
    }
}
