//! Hashed Timing Wheel — O(1) insert, O(expired) per tick.
//!
//! A fixed-size array of buckets where each bucket represents one tick
//! of wall-clock time (resolution chosen by the caller). Entries are
//! inserted into `bucket[(current + delay_ticks) % num_buckets]`.
//!
//! It serves the publish dedup window, and nothing else: the timers of the
//! broker run on `hierarchical_wheel`.

/// `T: Copy` keeps the implementation alloc-free per insert.
///
/// The wheel does NOT track time — it only knows ticks. The caller converts
/// wall-clock intervals into tick counts, and checks that what expires still
/// means something: nothing is ever taken out of the wheel early.
pub struct TimingWheel<T: Copy> {
    buckets: Box<[Vec<T>]>,
    current: usize,
    num_buckets: usize,
    len: usize,
}

impl<T: Copy> TimingWheel<T> {
    /// Create a new wheel with the given number of buckets.
    ///
    /// Each bucket represents one tick. With 1-second resolution:
    /// - 60 buckets = covers up to 60 seconds of delay.
    /// - 120 buckets = covers up to 120 seconds.
    ///
    /// Delays exceeding `num_buckets` ticks are clamped to the last bucket.
    pub fn new(num_buckets: usize) -> Self {
        assert!(num_buckets > 0, "wheel must have at least 1 bucket");
        let buckets: Vec<Vec<T>> = (0..num_buckets).map(|_| Vec::new()).collect();
        Self {
            buckets: buckets.into_boxed_slice(),
            current: 0,
            num_buckets,
            len: 0,
        }
    }

    /// Insert an entry that expires `delay_ticks` from now.
    ///
    /// If `delay_ticks >= num_buckets`, it is clamped to `num_buckets - 1`.
    /// O(1) amortized (Vec::push).
    #[inline]
    pub fn insert(&mut self, entry: T, delay_ticks: u32) {
        let ticks = (delay_ticks as usize).min(self.num_buckets - 1);
        let bucket = (self.current + ticks) % self.num_buckets;
        self.buckets[bucket].push(entry);
        self.len += 1;
    }

    /// Advance the wheel by one tick. Returns expired entries from the
    /// current bucket (drained — bucket is empty after this call).
    #[inline]
    pub fn advance(&mut self) -> Vec<T> {
        self.current = (self.current + 1) % self.num_buckets;
        let bucket = core::mem::take(&mut self.buckets[self.current]);
        self.len -= bucket.len();
        bucket
    }

    /// Advance the wheel by one tick, draining expired entries into the
    /// provided buffer. Avoids allocation when the caller reuses a buffer.
    #[inline]
    pub fn advance_into(&mut self, out: &mut Vec<T>) {
        self.current = (self.current + 1) % self.num_buckets;
        out.clear();
        out.append(&mut self.buckets[self.current]);
        self.len -= out.len();
    }

    /// Number of entries currently in the wheel (across all buckets).
    #[inline]
    pub fn len(&self) -> usize {
        self.len
    }

    /// True if no entries in any bucket.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn basic_insert_and_advance() {
        let mut w = TimingWheel::new(4);
        w.insert(100u64, 2); // expires 2 ticks from now
        assert_eq!(w.len(), 1);
        assert!(w.advance().is_empty()); // tick 1
        assert_eq!(w.len(), 1);
        assert_eq!(w.advance(), [100]); // tick 2
        assert!(w.is_empty());
    }

    #[test]
    fn multiple_entries_same_bucket() {
        let mut w = TimingWheel::new(8);
        (1..=3u64).for_each(|e| w.insert(e, 3));
        assert_eq!(w.len(), 3);
        w.advance(); // tick 1
        w.advance(); // tick 2
        assert_eq!(w.advance(), [1, 2, 3]); // tick 3
        assert!(w.is_empty());
    }

    #[test]
    fn delay_clamped_to_max() {
        let mut w = TimingWheel::new(4);
        // delay=100 but wheel only has 4 buckets → clamped to 3
        w.insert(42u64, 100);
        w.advance(); // 1
        w.advance(); // 2
        assert_eq!(w.advance(), [42]); // 3
    }

    #[test]
    fn wrap_around() {
        let mut w = TimingWheel::new(4);
        // Advance 3 times to move current to bucket 3
        w.advance();
        w.advance();
        w.advance();
        w.insert(7u64, 2); // should land in bucket (3+2)%4 = 1
        assert!(w.advance().is_empty()); // current=0, no entries
        assert_eq!(w.advance(), [7]); // current=1
    }

    #[test]
    fn advance_into_reuses_buffer() {
        let mut w = TimingWheel::new(4);
        w.insert(1u64, 1);
        w.insert(2, 1);
        let mut buf = vec![999];
        w.advance_into(&mut buf);
        assert_eq!(buf, [1, 2]);
        assert!(w.is_empty());
    }

    /// `advance` moves on before it drains: what is put in the bucket the
    /// wheel stands on waits for a whole turn.
    #[test]
    fn no_delay_is_a_whole_turn() {
        let mut w = TimingWheel::new(4);
        w.insert(9u64, 0);
        assert!((0..3).all(|_| w.advance().is_empty()));
        assert_eq!(w.advance(), [9]);
    }
}
