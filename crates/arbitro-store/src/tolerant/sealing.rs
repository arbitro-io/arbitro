//! Finishing a full segment in a thread of its own: a sync of 64 MB takes tens
//! of milliseconds, and whoever publishes would wait for it.

use std::fs::OpenOptions;
use std::io::{self, Write};
use std::path::Path;
use std::thread::{Builder, JoinHandle};

use memmap2::Mmap;

use super::recovery::scan_records;
use crate::durable_file::replace_file;
use crate::segment;

/// The segment that is being finished. Dropping it waits until it is.
pub(super) struct Sealing {
    first_seq: u64,
    thread: Option<JoinHandle<()>>,
}

impl Sealing {
    pub fn start(base: &Path, first_seq: u64, len: u32) -> Self {
        let dir = base.to_owned();
        let work = move || finish(&dir, first_seq, len);
        let thread = Builder::new().name("arbitro-seal".into()).spawn(work);
        if let Err(e) = &thread {
            tracing::warn!(error = %e, "tolerant store: no thread to seal a segment, doing it here");
            finish(base, first_seq, len);
        }
        Self { first_seq, thread: thread.ok() }
    }

    /// Whether files named after `first_seq` may still be written.
    pub fn is_busy_with(&self, first_seq: u64) -> bool {
        self.first_seq == first_seq && self.thread.as_ref().is_some_and(|t| !t.is_finished())
    }
}

impl Drop for Sealing {
    fn drop(&mut self) {
        if self.thread.take().is_some_and(|thread| thread.join().is_err()) {
            tracing::error!(segment = self.first_seq, "tolerant store: sealing a segment panicked");
        }
    }
}

/// Without its index the next start reads the whole segment, nothing more.
fn finish(base: &Path, first_seq: u64, len: u32) {
    if let Err(e) = sync_and_index(base, first_seq, len) {
        tracing::error!(error = %e, segment = first_seq, "tolerant store: segment not synced or not indexed");
    }
}

/// In this order: the index is believed without a look at the records, so it
/// must not tell of any that a power cut can still take.
fn sync_and_index(base: &Path, first_seq: u64, len: u32) -> io::Result<()> {
    let log = OpenOptions::new().read(true).write(true).open(segment::log_path(base, first_seq))?;
    if let Err(e) = log.set_len(u64::from(len)) {
        // Windows does not cut a mapped file. The rest of it reads as empty.
        tracing::debug!(error = %e, segment = first_seq, "tolerant store: segment not cut");
    }
    log.sync_all()?;
    if len == 0 {
        return Ok(());
    }
    let map = unsafe { Mmap::map(&log)? };
    replace_file(&segment::idx_path(base, first_seq), |out| {
        scan_records(&map, 0, 0).try_for_each(|record| out.write_all(&record.to_idx()))
    })
}
