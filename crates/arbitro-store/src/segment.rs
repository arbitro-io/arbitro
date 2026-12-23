//! Segment files. Everything a segment owns is named after its first seq:
//! `<first>.log` holds the records, `<first>.idx` their index once sealed,
//! `<first>.tombstones` the seqs that died after that.

use memmap2::MmapMut;
use std::fs::{self, OpenOptions};
use std::path::{Path, PathBuf};

pub fn log_path(base: &Path, first_seq: u64) -> PathBuf {
    base.join(format!("{first_seq:020}.log"))
}

pub fn idx_path(base: &Path, first_seq: u64) -> PathBuf {
    base.join(format!("{first_seq:020}.idx"))
}

pub fn tombstones_path(base: &Path, first_seq: u64) -> PathBuf {
    base.join(format!("{first_seq:020}.tombstones"))
}

/// First seqs of the segments on disk, in order.
pub fn list(base: &Path) -> std::io::Result<Vec<u64>> {
    let mut found: Vec<u64> = fs::read_dir(base)?
        .filter_map(|entry| entry.ok())
        .map(|entry| entry.path())
        .filter(|path| path.extension().is_some_and(|ext| ext == "log"))
        .filter_map(|path| path.file_stem()?.to_str()?.parse().ok())
        .collect();
    found.sort_unstable();
    Ok(found)
}

/// Truncates: a file already there held nothing recovery could use, and its
/// leftovers would be read back after the new records.
pub fn create_active(path: &Path, bytes: u64) -> std::io::Result<MmapMut> {
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(true)
        .open(path)?;
    file.set_len(bytes)?;
    unsafe { MmapMut::map_mut(&file) }
}

/// What is taken from the disk at once: a segment that is hardly used stays
/// small, and there is one call for some two thousand small records.
const PIECE: usize = 256 * 1024;

/// Take room on the disk up to `end`, where `taken` is had already. Returns up
/// to where there is room now. A write past it can kill the process.
#[cold]
pub fn take_room(map: &MmapMut, taken: usize, end: usize) -> std::io::Result<usize> {
    let end = end.next_multiple_of(PIECE).min(map.len());
    populate(map, taken, end - taken)?;
    Ok(end)
}

#[cfg(target_os = "linux")]
fn populate(map: &MmapMut, at: usize, len: usize) -> std::io::Result<()> {
    use std::io::ErrorKind;
    match map.advise_range(memmap2::Advice::PopulateWrite, at, len) {
        // Linux before 5.14 does not know the call.
        Err(e) if e.kind() != ErrorKind::InvalidInput => Err(ErrorKind::StorageFull.into()),
        _ => Ok(()),
    }
}

/// Only Linux can be asked.
#[cfg(not(target_os = "linux"))]
fn populate(_map: &MmapMut, _at: usize, _len: usize) -> std::io::Result<()> {
    Ok(())
}

/// Delete a segment's files. Its mapping must be gone already: Windows does
/// not delete a mapped file.
pub fn remove(base: &Path, first_seq: u64) {
    for path in [
        log_path(base, first_seq),
        idx_path(base, first_seq),
        tombstones_path(base, first_seq),
    ] {
        match fs::remove_file(&path) {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => {
                tracing::warn!(error = %e, path = %path.display(), "tolerant store: segment file not removed");
            }
            _ => {}
        }
    }
}
