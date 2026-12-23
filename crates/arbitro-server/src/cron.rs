//! Cron subsystem — in-memory scheduled job registry.
//!
//! Cron jobs live entirely in memory. When a client calls `CreateCron`,
//! the broker registers the schedule and the originating connection.
//! A background task (`cron_loop`) looks every second, fires mature
//! jobs by sending a `CronFire` frame to exactly one registered worker
//! (round-robin), and unless the job allows overlaps waits for a `CronAck`
//! before the next fire.
//!
//! Multiple connections can register the same cron name — the name is
//! the dedup key. The broker picks one worker per fire (queue semantics).
//! On disconnect, the connection is removed from the worker list. If
//! the list empties, the slot is removed.

use std::collections::hash_map::Entry;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use arbitro_proto::wire::cron::{encode_cron_fire, CreateCronBody, CronInfo};
use bytes::Bytes;
use croner::Cron;
use jiff::tz::TimeZone;
use jiff::Timestamp;
use parking_lot::Mutex;
use tokio::sync::watch;
use tokio::task::JoinSet;
use tracing::{debug, info, warn};

use crate::transport::registry::ConnectionRegistry;

/// SEC-7: hard cap on distinct cron names in the registry, to bound
/// memory in the face of a client hammering CreateCron with unique names.
const MAX_CRON_SLOTS: usize = 10_000;
/// SEC-7: hard cap on worker connections registered against a single
/// cron slot.
const MAX_WORKERS_PER_SLOT: usize = 1_000;

/// ROB-20: for a client that asks for no timeout. A worker that hangs would
/// hold the job forever.
const DEFAULT_TIMEOUT_MS: u32 = 3_600_000; // 1 hour

/// Why a cron was not created.
#[derive(Debug, PartialEq, Eq)]
pub enum CronRefused {
    /// Nobody can follow it. The text says why.
    Schedule(String),
    /// SEC-7: the broker has all the crons, or this one all the workers, that
    /// it may have.
    Full,
}

// ── Schedule ────────────────────────────────────────────────────────────────

/// When a job runs, by the clock of its zone.
struct Schedule {
    cron: Cron,
    zone: TimeZone,
}

impl Schedule {
    fn parse(every: &str, tz: Option<&str>) -> Result<Self, String> {
        let cron = every.parse().map_err(|e| format!("schedule '{every}': {e}"))?;
        let zone = match tz {
            None | Some("") => TimeZone::UTC,
            Some(name) => TimeZone::get(name).map_err(|e| e.to_string())?,
        };
        Ok(Self { cron, zone })
    }

    /// `None`: never again.
    fn after(&self, time: Timestamp) -> Option<Timestamp> {
        let time = time.to_zoned_datetime(self.zone.clone());
        let next = self.cron.find_next_occurrence(&time, false).ok()?;
        Some(next.timestamp())
    }
}

// ── CronSlot ────────────────────────────────────────────────────────────────

/// A fire whose handler did not answer yet.
struct Running {
    conn_id: u64,
    since: Instant,
}

/// A single cron schedule with its worker pool.
struct CronSlot {
    schedule: Schedule,
    /// As the client wrote them, for ListCrons.
    every: String,
    tz: Option<String>,
    timeout: Duration,
    /// Whether concurrent fires are allowed.
    overlap: bool,
    /// Registered worker connections.
    connections: Vec<u64>,
    /// Round-robin cursor.
    cursor: usize,
    /// The last fire.
    running: Option<Running>,
    next_fire: Option<Timestamp>,
    /// Monotonic fire counter.
    fire_count: u64,
}

impl CronSlot {
    /// Pick the next worker connection (round-robin).
    fn next_worker(&mut self) -> Option<u64> {
        let conn = *self.connections.get(self.cursor).or(self.connections.first())?;
        self.cursor = (self.cursor + 1) % self.connections.len();
        Some(conn)
    }

    /// Remove a connection from the worker list.
    fn remove_connection(&mut self, conn_id: u64) {
        self.connections.retain(|&c| c != conn_id);
        self.answered(conn_id);
    }

    /// `conn_id` is not at work anymore. Another one may be: whoever was given
    /// up on can still answer.
    fn answered(&mut self, conn_id: u64) {
        self.running.take_if(|running| running.conn_id == conn_id);
    }

    /// Who runs the job now, if it is time and nobody else is at it.
    fn fire(&mut self, name: &Bytes, now: Timestamp) -> Option<(u64, Bytes)> {
        let due = self.next_fire.filter(|due| *due <= now)?;
        self.next_fire = self.schedule.after(now);
        if self.running.take_if(|running| running.since.elapsed() >= self.timeout).is_some() {
            warn!(?name, "cron handler timed out");
        }
        if self.running.is_some() && !self.overlap {
            debug!(?name, "cron fire skipped, the one before it runs");
            return None;
        }
        let conn_id = self.next_worker()?;
        self.fire_count += 1;
        self.running = Some(Running { conn_id, since: Instant::now() });
        let due_ms = due.as_millisecond().max(0) as u64;
        debug!(?name, conn_id, fire_count = self.fire_count, "cron fired");
        // Seq 0: nobody asked for it.
        Some((conn_id, encode_cron_fire(0, name, due_ms, self.fire_count)))
    }
}

// ── CronRegistry ────────────────────────────────────────────────────────────

/// Thread-safe registry of all active cron jobs.
#[derive(Default)]
pub struct CronRegistry {
    inner: Mutex<HashMap<Bytes, CronSlot>>,
}

impl CronRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    /// Register a cron job. If the name already exists, just add the
    /// connection to the worker pool. `false`: it was in it.
    pub fn create(&self, asked: CreateCronBody, conn_id: u64) -> Result<bool, CronRefused> {
        let CreateCronBody { name, every, tz, timeout_ms, overlap } = asked;
        let schedule = Schedule::parse(&every, tz.as_deref()).map_err(CronRefused::Schedule)?;
        let Some(next_fire) = schedule.after(Timestamp::now()) else {
            return Err(CronRefused::Schedule(format!("schedule '{every}' never comes")));
        };

        let mut map = self.inner.lock();
        let slots = map.len();
        match map.entry(Bytes::from(name)) {
            Entry::Occupied(mut slot) => {
                let workers = &mut slot.get_mut().connections;
                if workers.contains(&conn_id) {
                    return Ok(false);
                }
                if workers.len() >= MAX_WORKERS_PER_SLOT {
                    return Err(CronRefused::Full);
                }
                workers.push(conn_id);
                debug!(name = ?slot.key(), conn_id, "cron worker added");
            }
            Entry::Vacant(_) if slots >= MAX_CRON_SLOTS => return Err(CronRefused::Full),
            Entry::Vacant(free) => {
                info!(name = ?free.key(), every, tz, "cron created");
                let timeout_ms = if timeout_ms == 0 { DEFAULT_TIMEOUT_MS } else { timeout_ms };
                free.insert(CronSlot {
                    schedule,
                    every,
                    tz,
                    timeout: Duration::from_millis(timeout_ms.into()),
                    overlap,
                    connections: vec![conn_id],
                    cursor: 0,
                    running: None,
                    next_fire: Some(next_fire),
                    fire_count: 0,
                });
            }
        }
        Ok(true)
    }

    /// Delete a cron job entirely (not just remove a worker). Returns the
    /// workers it had, or `None` if there is no such cron.
    pub fn delete(&self, name: &[u8]) -> Option<Vec<u64>> {
        let slot = self.inner.lock().remove(name)?;
        info!(name = %String::from_utf8_lossy(name), "cron deleted");
        Some(slot.connections)
    }

    /// List all active cron jobs.
    pub fn list(&self) -> Vec<CronInfo> {
        let map = self.inner.lock();
        map.iter()
            .map(|(name, slot)| CronInfo {
                name: String::from_utf8_lossy(name).to_string(),
                every: slot.every.clone(),
                tz: slot.tz.clone(),
                workers: slot.connections.len() as u32,
                paused: false,
            })
            .collect()
    }

    /// Remove a connection from ALL cron slots. Called on disconnect.
    pub fn remove_connection(&self, conn_id: u64) {
        self.inner.lock().retain(|name, slot| {
            slot.remove_connection(conn_id);
            if slot.connections.is_empty() {
                debug!(?name, "cron removed (no workers)");
            }
            !slot.connections.is_empty()
        });
    }

    /// The handler of `conn_id` ended, well or not. Called when CronAck
    /// arrives.
    pub fn ack(&self, name: &[u8], conn_id: u64) {
        if let Some(slot) = self.inner.lock().get_mut(name) {
            slot.answered(conn_id);
        }
    }

    /// The fires that are due, each with the connection it goes to.
    pub fn tick(&self, now: Timestamp) -> Vec<(u64, Bytes)> {
        let mut map = self.inner.lock();
        map.iter_mut().filter_map(|(name, slot)| slot.fire(name, now)).collect()
    }
}

// ── cron_loop ───────────────────────────────────────────────────────────────

/// Background task that looks at the cron registry as each second begins and
/// sends CronFire frames to the chosen worker connections.
pub async fn cron_loop(
    registry: Arc<CronRegistry>,
    connections: ConnectionRegistry,
    mut shutdown: watch::Receiver<bool>,
) {
    let mut late = JoinSet::new();
    loop {
        let gone = Duration::from_nanos(Timestamp::now().subsec_nanosecond().unsigned_abs().into());
        tokio::select! {
            _ = tokio::time::sleep(Duration::from_secs(1).saturating_sub(gone)) => {}
            _ = shutdown.changed() => {
                info!("cron_loop shutting down");
                return;
            }
        }
        while late.try_join_next().is_some() {}
        for (conn_id, frame) in registry.tick(Timestamp::now()) {
            let Some(session) = connections.session(conn_id) else {
                warn!(conn_id, "cron fire lost, its worker is gone");
                continue;
            };
            let Err(frame) = session.offer(frame) else { continue };
            // Its worker has other things to read first.
            late.spawn(async move {
                if !session.send_in_turn(frame).await {
                    warn!(conn_id, "cron fire lost, its worker is gone");
                }
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn next(every: &str, tz: &str, after: &str) -> String {
        let schedule = Schedule::parse(every, Some(tz)).unwrap();
        schedule.after(after.parse().unwrap()).unwrap().to_string()
    }

    #[test]
    fn a_schedule_is_read_by_the_clock_of_its_zone() {
        let noon = |tz, day: &str| next("0 12 * * *", tz, &format!("{day}T00:00:00Z"));
        assert_eq!(noon("", "2026-01-10"), "2026-01-10T12:00:00Z");
        // Winter and summer time.
        assert_eq!(noon("America/New_York", "2026-01-10"), "2026-01-10T17:00:00Z");
        assert_eq!(noon("America/New_York", "2026-07-10"), "2026-07-10T16:00:00Z");
    }

    /// 02:30 does not exist on 2026-03-08 in New York, and 01:30 comes twice
    /// on 2026-11-01.
    #[test]
    fn a_daily_job_runs_once_on_the_days_the_clocks_change() {
        let every = |time, after| next(time, "America/New_York", after);
        assert_eq!(every("30 2 * * *", "2026-03-08T05:00:00Z"), "2026-03-08T07:00:00Z");
        assert_eq!(every("30 2 * * *", "2026-03-08T07:00:00Z"), "2026-03-09T06:30:00Z");
        assert_eq!(every("30 1 * * *", "2026-11-01T04:00:00Z"), "2026-11-01T05:30:00Z");
        assert_eq!(every("30 1 * * *", "2026-11-01T05:30:00Z"), "2026-11-02T06:30:00Z");
    }

    fn body(every: &str) -> CreateCronBody {
        let (name, every) = ("job".to_string(), every.to_string());
        CreateCronBody { name, every, tz: None, timeout_ms: 0, overlap: false }
    }

    #[test]
    fn a_schedule_that_never_comes_is_refused() {
        let refused = CronRegistry::new().create(body("0 0 30 2 *"), 1);
        assert!(matches!(refused, Err(CronRefused::Schedule(_))), "{refused:?}");
    }

    #[test]
    fn a_fire_says_when_it_was_due_and_who_may_answer_it() {
        let crons = CronRegistry::new();
        assert_eq!(crons.create(body("* * * * *"), 1), Ok(true));
        assert_eq!(crons.create(body("* * * * *"), 2), Ok(true));
        assert_eq!(crons.create(body("* * * * *"), 2), Ok(false));
        let later = |minutes: i64| Timestamp::now() + jiff::SignedDuration::from_mins(minutes);

        let fires = crons.tick(later(2));
        let (conn_id, frame) = &fires[0];
        let fire = arbitro_proto::wire::cron::decode_cron_fire(
            &frame[arbitro_proto::v2::header::HEADER_SIZE..],
        );
        assert_eq!((fires.len(), *conn_id), (1, 1));
        assert_eq!(fire.unwrap().fire_time_ms % 60_000, 0);

        crons.ack(b"job", 2);
        assert!(crons.tick(later(4)).is_empty(), "worker 1 is still at it");
        crons.ack(b"job", 1);
        assert_eq!(crons.tick(later(6)).len(), 1);
        assert_eq!(crons.delete(b"job"), Some(vec![1, 2]));
        assert_eq!(crons.delete(b"job"), None);
    }
}
