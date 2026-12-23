//! Segment files. Everything a segment owns is named after its first seq:
//! `<first>.log` holds the records, `<first>.idx` their index once sealed,
//! `<first>.tombstones` the seqs that died after that.

use memmap2::{Mmap, MmapMut};
use std::fs::{self, File, OpenOptions};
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

pub fn seal(path: &Path, len: u32) -> std::io::Result<Mmap> {
    let file = OpenOptions::new().write(true).open(path)?;
    file.set_len(len as u64)?;
    let sealed_file = File::open(path)?;
    unsafe { Mmap::map(&sealed_file) }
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
