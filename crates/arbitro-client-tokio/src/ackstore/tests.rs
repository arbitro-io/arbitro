//! Real tests for the ackstore WAL: crash recovery, TTL, corruption, snapshot,
//! ConfirmUpTo, compaction, concurrency — mirroring the Go suite.
#![allow(dead_code)] // test clock helper exposes set/add for symmetry

use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use super::memory::MemoryStore;
use super::store::{Store, StoreError};
use super::wal::{Wal, WalConfig};

/// Injectable clock for deterministic TTL tests.
struct FakeClock(Arc<AtomicI64>);
impl FakeClock {
    fn new(start: i64) -> Self {
        FakeClock(Arc::new(AtomicI64::new(start)))
    }
    fn clock(&self) -> super::wal::Clock {
        let c = self.0.clone();
        Arc::new(move || c.load(Ordering::Relaxed))
    }
    fn set(&self, ms: i64) {
        self.0.store(ms, Ordering::Relaxed);
    }
    fn add(&self, ms: i64) {
        self.0.fetch_add(ms, Ordering::Relaxed);
    }
}

fn tmp_dir() -> std::path::PathBuf {
    let mut p = std::env::temp_dir();
    // Unique-ish without external deps: pid + a monotonic counter.
    use std::sync::atomic::AtomicU64;
    static CTR: AtomicU64 = AtomicU64::new(0);
    let n = CTR.fetch_add(1, Ordering::Relaxed);
    p.push(format!("ackstore-test-{}-{}", std::process::id(), n));
    std::fs::create_dir_all(&p).unwrap();
    p
}

fn open(dir: &std::path::Path, fsync: bool) -> Arc<Wal> {
    let mut cfg = WalConfig::new(dir);
    cfg.fsync = fsync;
    Wal::open(cfg).unwrap()
}

// --- basic correctness ---

#[test]
fn basic_dedup() {
    let dir = tmp_dir();
    let w = open(&dir, false);
    let s = w.slot("orders", "worker").unwrap();
    assert!(s.check_record(1).unwrap(), "first is new");
    assert!(!s.check_record(1).unwrap(), "redelivery is dup");
    assert!(s.check_record(2).unwrap(), "2 is new");
    w.close().unwrap();
    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn fresh_gate() {
    let dir = tmp_dir();
    let w = open(&dir, false);
    let s = w.slot("s", "c").unwrap();
    assert!(s.fresh(100), "fresh on empty");
    s.check_record(50).unwrap();
    assert!(s.fresh(51), "above max is fresh");
    assert!(!s.fresh(50), "in-bounds needs check");
    w.close().unwrap();
    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn consumer_recreate_same_name() {
    let dir = tmp_dir();
    let w = open(&dir, false);
    let s1 = w.slot("jobs", "worker").unwrap();
    assert!(s1.check_record(100).unwrap());
    w.sync().unwrap();
    // Recreated under SAME name → same slot → job recognized as done.
    let s2 = w.slot("jobs", "worker").unwrap();
    assert!(!s2.check_record(100).unwrap(), "must dedup after recreate");
    w.close().unwrap();
    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn consumer_recreate_different_name() {
    let dir = tmp_dir();
    let w = open(&dir, false);
    w.slot("jobs", "worker").unwrap().check_record(100).unwrap();
    let s2 = w.slot("jobs", "worker-v2").unwrap();
    assert!(s2.check_record(100).unwrap(), "different name = fresh");
    w.close().unwrap();
    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn same_seq_different_streams() {
    let dir = tmp_dir();
    let w = open(&dir, false);
    w.slot("orders", "w").unwrap().check_record(42).unwrap();
    let pay = w.slot("payments", "w").unwrap();
    assert!(pay.check_record(42).unwrap(), "seq is stream-scoped");
    w.close().unwrap();
    std::fs::remove_dir_all(&dir).ok();
}

// --- crash recovery ---

#[test]
fn crash_recovery() {
    let dir = tmp_dir();
    {
        let w = open(&dir, true);
        let s = w.slot("orders", "worker").unwrap();
        for seq in 1..=100 {
            s.check_record(seq).unwrap();
        }
        w.sync().unwrap();
        // Drop without close = crash (but synced, so durable).
    }
    let w2 = open(&dir, true);
    let s = w2.slot("orders", "worker").unwrap();
    for seq in 1..=100 {
        assert!(!s.check_record(seq).unwrap(), "seq {seq} should survive");
    }
    assert!(s.check_record(101).unwrap(), "101 is new");
    w2.close().unwrap();
    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn confirm_survives_restart() {
    let dir = tmp_dir();
    {
        let w = open(&dir, true);
        let s = w.slot("s", "c").unwrap();
        s.check_record(1).unwrap();
        s.check_record(2).unwrap();
        s.check_record(3).unwrap();
        s.confirm(2).unwrap();
        w.sync().unwrap();
        w.close().unwrap();
    }
    let w2 = open(&dir, false);
    let s = w2.slot("s", "c").unwrap();
    assert!(!s.check_record(1).unwrap(), "1 tracked");
    assert!(!s.check_record(3).unwrap(), "3 tracked");
    assert!(s.check_record(2).unwrap(), "2 confirmed → fresh");
    w2.close().unwrap();
    std::fs::remove_dir_all(&dir).ok();
}

// --- TTL ---

#[test]
fn ttl_expiry() {
    let dir = tmp_dir();
    let clk = FakeClock::new(1_000_000);
    let mut cfg = WalConfig::new(&dir);
    cfg.ttl = Some(Duration::from_millis(1000));
    cfg.sweep_interval = Duration::from_millis(60);
    cfg.now = clk.clock();
    let w = Wal::open(cfg).unwrap();
    let s = w.slot("s", "c").unwrap();
    s.check_record(1).unwrap();
    clk.add(2000);
    // Wait for the sweeper.
    let mut ok = false;
    for _ in 0..40 {
        if w.metrics().expired >= 1 {
            ok = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    assert!(ok, "expected expiry");
    assert!(s.check_record(1).unwrap(), "fresh after expiry");
    w.close().unwrap();
    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn ttl_not_resurrected_on_restart() {
    let dir = tmp_dir();
    let clk1 = FakeClock::new(1_000_000);
    {
        let mut cfg = WalConfig::new(&dir);
        cfg.fsync = true;
        cfg.now = clk1.clock();
        let w = Wal::open(cfg).unwrap();
        w.slot("s", "c").unwrap().check_record(1).unwrap();
        w.sync().unwrap();
        w.close().unwrap();
    }
    // Reopen far in the future with a TTL → old record must not resurrect.
    let clk2 = FakeClock::new(1_000_000 + 10_000_000);
    let mut cfg = WalConfig::new(&dir);
    cfg.ttl = Some(Duration::from_millis(1000));
    cfg.now = clk2.clock();
    let w2 = Wal::open(cfg).unwrap();
    let s = w2.slot("s", "c").unwrap();
    assert!(s.check_record(1).unwrap(), "expired-on-restart is fresh");
    w2.close().unwrap();
    std::fs::remove_dir_all(&dir).ok();
}

// --- corruption ---

#[test]
fn torn_tail_truncated() {
    let dir = tmp_dir();
    {
        let w = open(&dir, true);
        let s = w.slot("s", "c").unwrap();
        s.check_record(1).unwrap();
        s.check_record(2).unwrap();
        w.sync().unwrap();
        w.close().unwrap();
    }
    // Append garbage.
    use std::io::Write;
    let mut f = std::fs::OpenOptions::new()
        .append(true)
        .open(dir.join("ackstore.log"))
        .unwrap();
    f.write_all(&[0xFF, 0xFF, 0x00]).unwrap();
    drop(f);

    let w2 = open(&dir, false);
    let s = w2.slot("s", "c").unwrap();
    assert!(!s.check_record(1).unwrap(), "1 recovered");
    assert!(!s.check_record(2).unwrap(), "2 recovered");
    assert!(s.check_record(3).unwrap(), "write after recovery works");
    w2.sync().unwrap();
    w2.close().unwrap();
    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn corrupt_crc_truncated() {
    let dir = tmp_dir();
    {
        let w = open(&dir, true);
        let s = w.slot("s", "c").unwrap();
        s.check_record(1).unwrap();
        s.check_record(2).unwrap();
        s.check_record(3).unwrap();
        w.sync().unwrap();
        w.close().unwrap();
    }
    let path = dir.join("ackstore.log");
    let mut data = std::fs::read(&path).unwrap();
    let n = data.len();
    data[n - 6] ^= 0xFF; // corrupt a record near the end
    std::fs::write(&path, &data).unwrap();

    let w2 = open(&dir, false);
    let s = w2.slot("s", "c").unwrap();
    assert!(!s.check_record(1).unwrap(), "pre-corruption 1 survives");
    w2.close().unwrap();
    std::fs::remove_dir_all(&dir).ok();
}

// --- snapshot ---

#[test]
fn snapshot_restore() {
    let dir = tmp_dir();
    {
        let w = open(&dir, true);
        let s = w.slot("s", "c").unwrap();
        for seq in 1..=50 {
            s.check_record(seq).unwrap();
        }
        w.snapshot().unwrap();
        for seq in 51..=60 {
            s.check_record(seq).unwrap();
        }
        s.confirm(55).unwrap();
        w.sync().unwrap();
        w.close().unwrap();
    }
    let w2 = open(&dir, false);
    let s = w2.slot("s", "c").unwrap();
    for seq in 1..=60 {
        let is_new = s.check_record(seq).unwrap();
        if seq == 55 {
            assert!(is_new, "55 confirmed → fresh");
        } else {
            assert!(!is_new, "seq {seq} survives snapshot");
        }
    }
    w2.close().unwrap();
    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn an_ack_during_a_snapshot_survives_a_restart() {
    const SLOTS: u64 = 8;
    const ACKS: u64 = 5_000;
    for _ in 0..10 {
        let dir = tmp_dir();
        let w = open(&dir, false);
        // Several, so that they get in each other's way at the file.
        let acking: Vec<_> = (0..SLOTS)
            .map(|c| w.slot("s", &c.to_string()).unwrap())
            .map(|slot| std::thread::spawn(move || (1..=ACKS).try_for_each(|q| slot.record(q))))
            .collect();
        while acking.iter().any(|t| !t.is_finished()) {
            w.snapshot().unwrap();
        }
        for t in acking {
            t.join().unwrap().unwrap();
        }
        w.close().unwrap();

        let w = open(&dir, false);
        let live: usize = w.list_slots().iter().map(|s| s.live).sum();
        assert_eq!(live as u64, SLOTS * ACKS);
        w.close().unwrap();
        std::fs::remove_dir_all(&dir).ok();
    }
}

// --- the cap ---

#[test]
fn a_full_slot_is_still_full_after_a_restart() {
    const CAP: usize = 100;
    let dir = tmp_dir();
    let cfg = || {
        let mut cfg = WalConfig::new(&dir);
        cfg.max_cap = CAP;
        cfg
    };
    let w = Wal::open(cfg()).unwrap();
    let s = w.slot("s", "c").unwrap();
    for seq in 1..=10_000 {
        s.record(seq).unwrap();
    }
    assert_eq!(s.info().live, CAP);
    w.close().unwrap();

    let w = Wal::open(cfg()).unwrap();
    let s = w.slot("s", "c").unwrap();
    assert_eq!((s.info().live, s.info().min_seq), (CAP, 9_901));
    w.compact().unwrap();
    let left = w.metrics().file_size;
    assert!(left < 1024, "{CAP} seqs are live, and the log has {left} bytes");
    // And the oldest one makes room for the next.
    s.record(10_001).unwrap();
    assert_eq!((s.info().live, s.info().min_seq), (CAP, 9_902));
    w.close().unwrap();
    std::fs::remove_dir_all(&dir).ok();
}

// --- ConfirmUpTo ---

#[test]
fn confirm_up_to() {
    let dir = tmp_dir();
    let w = open(&dir, false);
    let s = w.slot("s", "c").unwrap();
    for seq in 1..=100 {
        s.check_record(seq).unwrap();
    }
    let removed = s.confirm_up_to(50).unwrap();
    assert_eq!(removed, 50);
    for seq in 1..=50 {
        assert!(!s.seen(seq), "seq {seq} dropped");
    }
    for seq in 51..=100 {
        assert!(s.seen(seq), "seq {seq} kept");
    }
    assert_eq!(s.info().live, 50);
    w.close().unwrap();
    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn confirm_up_to_survives_restart() {
    let dir = tmp_dir();
    {
        let w = open(&dir, true);
        let s = w.slot("s", "c").unwrap();
        for seq in 1..=100 {
            s.check_record(seq).unwrap();
        }
        s.confirm_up_to(60).unwrap();
        w.sync().unwrap();
        w.close().unwrap();
    }
    let w2 = open(&dir, false);
    let s = w2.slot("s", "c").unwrap();
    for seq in 1..=60 {
        assert!(
            s.check_record(seq).unwrap(),
            "seq {seq} fresh after confirm"
        );
    }
    w2.close().unwrap();
    std::fs::remove_dir_all(&dir).ok();
}

// --- compaction ---

#[test]
fn compact_shrinks_file() {
    let dir = tmp_dir();
    let w = open(&dir, true);
    let s = w.slot("s", "c").unwrap();
    for seq in 1..=10_000 {
        s.check_record(seq).unwrap();
    }
    s.confirm_up_to(9990).unwrap();
    w.sync().unwrap();
    let before = w.metrics().file_size;
    w.compact().unwrap();
    let after = w.metrics().file_size;
    assert!(after < before, "compaction shrinks: {before} → {after}");
    for seq in 9991..=10_000 {
        assert!(s.seen(seq), "seq {seq} survives compaction");
    }
    assert!(!s.seen(5000), "confirmed 5000 not seen");
    assert!(s.check_record(20000).unwrap(), "write after compaction");
    w.close().unwrap();
    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn the_log_does_not_grow_for_ever() {
    const DEAD_BYTES: i64 = 70 * 1024 * 1024;
    let dir = tmp_dir();
    let w = Wal::open(WalConfig::new(&dir)).unwrap();
    // Long names, so that few records make a long log.
    let stream = "s".repeat(60_000);
    let mut written = 0;
    while written < DEAD_BYTES {
        w.slot(&stream, "c").unwrap();
        w.delete_slot(&stream, "c").unwrap();
        written += stream.len() as i64;
    }
    w.sync().unwrap();
    let left = w.metrics().file_size;
    assert!(left < 1024, "nothing is live, and the log has {left} bytes");
    w.close().unwrap();
    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn a_log_that_is_all_live_is_not_rewritten_at_every_sync() {
    let dir = tmp_dir();
    let mut cfg = WalConfig::new(&dir);
    cfg.compact_at_bytes = 1024;
    let w = Wal::open(cfg).unwrap();
    let s = w.slot("s", "c").unwrap();
    for seq in 1..=1_000 {
        s.record(seq).unwrap();
    }
    w.sync().unwrap();
    let live = w.metrics().file_size;
    assert!(live > 1024, "all of it is live");

    s.record(1_001).unwrap();
    let with_one_more = w.metrics().file_size;
    w.sync().unwrap();
    assert_eq!(w.metrics().file_size, with_one_more, "there was nothing to win");
    w.close().unwrap();
    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn compact_survives_restart() {
    let dir = tmp_dir();
    {
        let w = open(&dir, true);
        let s = w.slot("orders", "worker").unwrap();
        for seq in 1..=500 {
            s.check_record(seq).unwrap();
        }
        s.confirm_up_to(490).unwrap();
        w.sync().unwrap();
        w.compact().unwrap();
        w.close().unwrap();
    }
    let w2 = open(&dir, false);
    let s = w2.slot("orders", "worker").unwrap();
    for seq in 491..=500 {
        assert!(
            !s.check_record(seq).unwrap(),
            "seq {seq} survives compact+restart"
        );
    }
    assert!(s.check_record(100).unwrap(), "confirmed 100 fresh");
    w2.close().unwrap();
    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn auto_compaction() {
    let dir = tmp_dir();
    let mut cfg = WalConfig::new(&dir);
    cfg.compact_at_bytes = 8 * 1024;
    let w = Wal::open(cfg).unwrap();
    let s = w.slot("s", "c").unwrap();
    for round in 0..20u64 {
        let base = round * 1000;
        for i in 0..1000 {
            s.check_record(base + i).unwrap();
        }
        s.confirm_up_to(base + 999).unwrap();
        w.sync().unwrap();
    }
    let size = w.metrics().file_size;
    assert!(size <= 64 * 1024, "auto-compaction bounds file: {size}");
    w.close().unwrap();
    std::fs::remove_dir_all(&dir).ok();
}

/// Regression (audit finding 2): async handlers ack out of order, so seq 101
/// can be recorded before 100. A `min_seq = fifo.first()` (insertion order)
/// would set min=101 and make `seen(100)` short-circuit to false via the
/// bounds gate (100 < 101) without ever consulting the exact set — a silent
/// dedup miss. `min_seq` must track the true minimum.
#[test]
fn out_of_order_record_still_seen() {
    let dir = tmp_dir();
    let w = open(&dir, false);
    let s = w.slot("s", "c").unwrap();
    s.check_record(101).unwrap();
    s.check_record(100).unwrap();
    s.check_record(102).unwrap();
    assert!(s.seen(100), "100 recorded out of order must still be seen");
    assert!(s.seen(101), "101 seen");
    assert!(s.seen(102), "102 seen");
    assert!(!s.seen(99), "99 never recorded");
    w.close().unwrap();

    // Same invariant for the memory backend.
    let m = MemoryStore::new(0);
    let ms = m.slot("s", "c").unwrap();
    ms.check_record(101).unwrap();
    ms.check_record(100).unwrap();
    assert!(ms.seen(100), "memory: 100 out of order still seen");
    assert!(!ms.seen(99), "memory: 99 never recorded");

    std::fs::remove_dir_all(&dir).ok();
}

/// Regression (audit finding 1): a slot whose live set has been fully confirmed
/// (empty) must keep its Register through compaction. Otherwise a record
/// written to that still-live slot AFTER compaction has no Register earlier in
/// the file, so replay can't map its slot_id → names and silently drops it (and
/// could reuse the id for a different consumer).
#[test]
fn compact_empty_slot_then_record_survives_restart() {
    let dir = tmp_dir();
    {
        let w = open(&dir, true);
        let s = w.slot("jobs", "worker").unwrap();
        for seq in 1..=100 {
            s.check_record(seq).unwrap();
        }
        s.confirm_up_to(100).unwrap(); // live set now empty
        w.sync().unwrap();
        w.compact().unwrap(); // must NOT drop the (empty) slot's Register
        assert!(
            s.check_record(200).unwrap(),
            "record after compaction on the now-empty slot"
        );
        w.sync().unwrap();
        w.close().unwrap();
    }
    // Reopen: the post-compaction record must be recoverable — its Register
    // survived compaction so replay maps slot_id → (jobs, worker).
    let w2 = open(&dir, false);
    let s = w2.slot("jobs", "worker").unwrap();
    assert!(
        !s.check_record(200).unwrap(),
        "post-compaction record must survive restart (dedup holds)"
    );
    assert!(s.check_record(50).unwrap(), "confirmed 50 is fresh again");
    w2.close().unwrap();
    std::fs::remove_dir_all(&dir).ok();
}

// --- concurrency ---

#[test]
fn concurrent_stress_with_restart() {
    let dir = tmp_dir();
    {
        let w = open(&dir, false);
        let s = w.slot("s", "c").unwrap();
        let mut handles = Vec::new();
        for g in 0..8u64 {
            let s = s.clone();
            handles.push(std::thread::spawn(move || {
                for i in 0..125u64 {
                    s.check_record(g * 125 + i).unwrap();
                }
            }));
        }
        for h in handles {
            h.join().unwrap();
        }
        w.sync().unwrap();
        w.close().unwrap();
    }
    let w2 = open(&dir, false);
    let s = w2.slot("s", "c").unwrap();
    let mut missing = 0;
    for seq in 0..1000 {
        if s.check_record(seq).unwrap() {
            missing += 1;
        }
    }
    assert_eq!(
        missing, 0,
        "no records lost across concurrent-write + restart"
    );
    w2.close().unwrap();
    std::fs::remove_dir_all(&dir).ok();
}

// --- storage location: configuration, defaults, failure modes ---

/// Serializes the tests that mutate `ARBITRO_ACKSTORE_DIR`; the test harness
/// runs them on parallel threads and the environment is process-wide.
static ENV_GUARD: std::sync::Mutex<()> = std::sync::Mutex::new(());

/// Runs `f` with `ARBITRO_ACKSTORE_DIR` set to `val`, restoring the previous
/// value (set or unset) afterwards.
fn with_env_dir<R>(val: Option<&std::path::Path>, f: impl FnOnce() -> R) -> R {
    let _g = ENV_GUARD.lock().unwrap_or_else(|p| p.into_inner());
    let prev = std::env::var_os(super::dir::ENV_DIR);
    match val {
        Some(p) => std::env::set_var(super::dir::ENV_DIR, p),
        None => std::env::remove_var(super::dir::ENV_DIR),
    }
    let out = f();
    match prev {
        Some(v) => std::env::set_var(super::dir::ENV_DIR, v),
        None => std::env::remove_var(super::dir::ENV_DIR),
    }
    out
}

#[test]
fn explicit_dir_is_used_verbatim_and_beats_env() {
    let dir = tmp_dir();
    let other = tmp_dir();
    let cfg = WalConfig::new(&dir);
    assert_eq!(cfg.dir.as_deref(), Some(dir.as_path()));
    let resolved = with_env_dir(Some(&other), || cfg.resolve_dir().unwrap());
    assert_eq!(resolved, dir, "an explicit dir must outrank the env var");
    std::fs::remove_dir_all(&dir).ok();
    std::fs::remove_dir_all(&other).ok();
}

#[test]
fn default_config_has_no_dir_and_resolves_to_env_override() {
    let dir = tmp_dir();
    let cfg = WalConfig::default();
    assert!(cfg.dir.is_none(), "default config carries no explicit dir");
    let resolved = with_env_dir(Some(&dir), || cfg.resolve_dir().unwrap());
    assert_eq!(resolved, dir);
    // `default_dir()` is the same resolution, exposed for callers that want to
    // log the path before opening.
    let d2 = with_env_dir(Some(&dir), || super::dir::default_dir().unwrap());
    assert_eq!(d2, dir);
    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn platform_default_dir_is_absolute_and_namespaced() {
    // With no override the default must be an absolute, arbitro-namespaced
    // path — never the cwd, never bare temp.
    let d = with_env_dir(None, super::dir::default_dir);
    match d {
        Ok(p) => {
            assert!(p.is_absolute(), "default dir must be absolute, got {p:?}");
            assert!(
                p.ends_with(std::path::Path::new("arbitro/ackstore")),
                "default dir must end with arbitro/ackstore, got {p:?}"
            );
            let cwd = std::env::current_dir().unwrap();
            assert!(!p.starts_with(&cwd) || cwd == std::path::Path::new("/"));
        }
        // A sandbox with no HOME/LOCALAPPDATA: must be a loud error, never a
        // silent cwd/temp fallback.
        Err(e) => assert!(matches!(e, StoreError::NoDefaultDir(_)), "got {e:?}"),
    }
}

#[test]
fn open_with_default_dir_writes_to_the_resolved_path() {
    let dir = tmp_dir();
    let target = dir.join("nested").join("store"); // also proves mkdir -p
    let w = with_env_dir(Some(&target), || Wal::open(WalConfig::default()).unwrap());
    assert_eq!(w.dir(), target.as_path());
    w.slot("s", "c").unwrap().check_record(1).unwrap();
    w.sync().unwrap();
    assert!(target.join("ackstore.log").is_file());
    w.close().unwrap();
    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn open_rejects_dir_that_is_a_regular_file() {
    let dir = tmp_dir();
    let file = dir.join("not-a-dir");
    std::fs::write(&file, b"x").unwrap();
    let err = Wal::open(WalConfig::new(&file)).unwrap_err();
    match &err {
        StoreError::BadDir { path, reason } => {
            assert_eq!(path, &file);
            assert!(reason.contains("not a directory"), "got {reason}");
        }
        other => panic!("expected BadDir, got {other:?}"),
    }
    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn open_rejects_dir_nested_under_a_regular_file() {
    let dir = tmp_dir();
    let file = dir.join("blocker");
    std::fs::write(&file, b"x").unwrap();
    let err = Wal::open(WalConfig::new(file.join("store"))).unwrap_err();
    assert!(
        matches!(err, StoreError::BadDir { .. }),
        "expected BadDir, got {err:?}"
    );
    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn second_writer_on_one_dir_is_refused_then_allowed_after_close() {
    let dir = tmp_dir();
    let first = Wal::open(WalConfig::new(&dir)).unwrap();
    assert!(
        super::lock::lock_path(&dir).is_file(),
        "open must create the lock file"
    );

    let err = Wal::open(WalConfig::new(&dir)).unwrap_err();
    match &err {
        StoreError::Locked(p) => assert_eq!(p, &dir),
        // Platforms without flock/share-modes document this as caller
        // responsibility; there the second open legitimately succeeds.
        other if cfg!(not(any(unix, windows))) => {
            panic!("unexpected error on lock-less platform: {other:?}")
        }
        other => panic!("expected Locked, got {other:?}"),
    }

    // Closing hands the directory over cleanly.
    first.close().unwrap();
    let second = Wal::open(WalConfig::new(&dir)).unwrap();
    second.close().unwrap();
    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn dropped_wal_releases_the_dir_lock() {
    // A crashed/forgotten store (no explicit close) must not wedge the
    // directory — the OS drops the lock with the file handle.
    let dir = tmp_dir();
    {
        let w = Wal::open(WalConfig::new(&dir)).unwrap();
        w.slot("s", "c").unwrap().check_record(1).unwrap();
        w.sync().unwrap();
    }
    let w2 = Wal::open(WalConfig::new(&dir)).unwrap();
    w2.close().unwrap();
    std::fs::remove_dir_all(&dir).ok();
}

#[cfg(unix)]
#[test]
fn open_reports_unwritable_dir_with_the_path() {
    use std::os::unix::fs::PermissionsExt;
    // root ignores the mode bits — nothing to assert there.
    if unsafe { libc::geteuid() } == 0 {
        return;
    }
    let dir = tmp_dir();
    let store = dir.join("ro");
    std::fs::create_dir_all(&store).unwrap();
    std::fs::set_permissions(&store, std::fs::Permissions::from_mode(0o500)).unwrap();

    let err = Wal::open(WalConfig::new(&store)).unwrap_err();
    match &err {
        StoreError::BadDir { path, reason } => {
            assert_eq!(path, &store);
            assert!(reason.contains("ackstore.lock"), "got {reason}");
        }
        other => panic!("expected BadDir, got {other:?}"),
    }
    std::fs::set_permissions(&store, std::fs::Permissions::from_mode(0o700)).unwrap();
    std::fs::remove_dir_all(&dir).ok();
}

// --- backend conformance ---

#[test]
fn memory_backend_dedup() {
    let m = MemoryStore::new(0);
    let s = m.slot("s", "c").unwrap();
    assert!(s.check_record(1).unwrap());
    assert!(!s.check_record(1).unwrap());
    assert_eq!(s.confirm_up_to(1).unwrap(), 1);
    assert!(s.check_record(1).unwrap(), "fresh after confirm_up_to");
}
