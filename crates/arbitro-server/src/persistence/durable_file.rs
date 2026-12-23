//! Replacing a file whole or not at all, also when the power goes.

use std::fs::File;
use std::io::{self, BufWriter, Write};
use std::path::{Path, PathBuf};

/// Put what `fill` writes in the place of `path`. When it returns the new
/// contents are on the disk; until then the old ones are.
pub fn replace_file(
    path: &Path,
    fill: impl FnOnce(&mut BufWriter<File>) -> io::Result<()>,
) -> io::Result<()> {
    // In the same directory: a rename across filesystems is not atomic.
    let mut tmp = path.as_os_str().to_owned();
    tmp.push(".tmp");
    let tmp = PathBuf::from(tmp);
    let written = write_synced(&tmp, fill).and_then(|()| rename_synced(&tmp, path));
    if written.is_err() {
        let _ = std::fs::remove_file(&tmp);
    }
    written
}

fn write_synced(
    path: &Path,
    fill: impl FnOnce(&mut BufWriter<File>) -> io::Result<()>,
) -> io::Result<()> {
    let mut out = BufWriter::new(File::create(path)?);
    fill(&mut out)?;
    out.flush()?;
    out.get_ref().sync_all()
}

/// The rename is in the directory: a power cut can undo it until that is
/// synced. Opened first, so that only a failing disk can fail after the rename.
#[cfg(unix)]
fn rename_synced(from: &Path, to: &Path) -> io::Result<()> {
    let dir = to.parent().filter(|dir| !dir.as_os_str().is_empty());
    let dir = File::open(dir.unwrap_or(Path::new(".")))?;
    std::fs::rename(from, to)?;
    dir.sync_all()
}

/// Only Unix opens a directory; a rename on NTFS is journaled.
#[cfg(not(unix))]
fn rename_synced(from: &Path, to: &Path) -> io::Result<()> {
    std::fs::rename(from, to)
}
