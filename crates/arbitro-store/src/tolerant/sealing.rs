//! Finishing full segments in a thread of its own: a sync of 64 MB takes tens
//! of milliseconds, and whoever publishes would wait for it.

use std::fs::OpenOptions;
use std::io::{self, Write};
use std::path::Path;
use std::sync::mpsc::{channel, Sender};
use std::sync::Arc;
use std::thread::{Builder, JoinHandle};

use memmap2::Mmap;

use super::recovery::scan_records;
use crate::durable_file::replace_file;
use crate::segment;

pub(super) struct Full {
    pub first_seq: u64,
    pub len: u32,
    /// Let go once its files are complete.
    pub _unfinished: Arc<()>,
}

/// The thread, from the first full segment on, and what it still has to do.
/// Nobody waits when the disk is slower than the publishers: the kernel slows
/// down who writes to too many pages.
#[derive(Default)]
pub(super) struct Sealing(Option<(Sender<Full>, JoinHandle<()>)>);

impl Sealing {
    pub fn queue(&mut self, base: &Path, full: Full) {
        if self.0.is_none() {
            self.0 = start(base);
        }
        let first_seq = full.first_seq;
        if self.0.as_ref().is_none_or(|(queue, _)| queue.send(full).is_err()) {
            tracing::error!(segment = first_seq, "tolerant store: segment not synced or not indexed");
        }
    }

    /// Until every segment is finished.
    pub fn wait(&mut self) {
        let Some((queue, thread)) = self.0.take() else {
            return;
        };
        drop(queue);
        if thread.join().is_err() {
            tracing::error!("tolerant store: sealing a segment panicked");
        }
    }
}

impl Drop for Sealing {
    fn drop(&mut self) {
        self.wait();
    }
}

fn start(base: &Path) -> Option<(Sender<Full>, JoinHandle<()>)> {
    let (queue, full) = channel::<Full>();
    let dir = base.to_owned();
    let work = move || full.iter().for_each(|full| finish(&dir, &full));
    let thread = Builder::new().name("arbitro-seal".into()).spawn(work);
    let thread = thread.inspect_err(|e| tracing::warn!(error = %e, "tolerant store: no thread"));
    Some((queue, thread.ok()?))
}

/// Without its index the next start reads the whole segment, nothing more.
fn finish(base: &Path, full: &Full) {
    if let Err(e) = sync_and_index(base, full.first_seq, full.len) {
        tracing::error!(error = %e, segment = full.first_seq, "tolerant store: segment not synced or not indexed");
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
        let mut crc = crc32fast::Hasher::new();
        for record in scan_records(&map, 0, 0) {
            let record = record.to_idx();
            crc.update(&record);
            out.write_all(&record)?;
        }
        out.write_all(&crc.finalize().to_le_bytes())
    })
}
