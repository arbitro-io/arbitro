//! Room for the next records: in the active segment, in a new one, and on the
//! disk.

use std::io::ErrorKind;

use super::TolerantStore;
use crate::segment;
use crate::store::StoreError;

impl TolerantStore {
    /// The active segment with room for `needed` more bytes, which fit in one.
    #[inline]
    pub(super) fn make_room(&mut self, needed: u64) -> Result<(), StoreError> {
        match &self.active {
            Some(active) if u64::from(active.len) + needed <= u64::from(active.taken) => Ok(()),
            _ => self.take_room(needed),
        }
    }

    #[cold]
    fn take_room(&mut self, needed: u64) -> Result<(), StoreError> {
        let outcome = self.take_from_disk(needed);
        let full = outcome == Err(StoreError::Io(ErrorKind::StorageFull));
        // Not for each message: the log may be on the same disk.
        if full != self.disk_full {
            self.disk_full = full;
            let path = self.base_path.display();
            if full {
                tracing::error!(%path, "tolerant store: the disk is full — messages are refused until there is room");
            } else {
                tracing::info!(%path, "tolerant store: there is room on the disk again");
            }
        }
        outcome
    }

    fn take_from_disk(&mut self, needed: u64) -> Result<(), StoreError> {
        if self.active.as_ref().is_some_and(|a| u64::from(a.len) + needed > self.segment_bytes) {
            self.rotate()?;
        }
        let Some(active) = self.active.as_mut() else {
            return Err(StoreError::Io(ErrorKind::NotConnected));
        };
        let end = active.len as usize + needed as usize;
        active.taken = segment::take_room(&active.map, active.taken as usize, end)? as u32;
        Ok(())
    }
}
