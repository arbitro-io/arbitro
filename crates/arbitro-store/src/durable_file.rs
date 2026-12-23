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

/// The names of files are in their directory: a power cut can undo a rename or
/// take a new file until that is synced.
#[cfg(unix)]
pub fn sync_dir(dir: &Path) -> io::Result<()> {
    open_dir(dir)?.sync_all()
}

/// The directory is opened first, so that only a failing disk can fail after
/// the rename.
#[cfg(unix)]
fn rename_synced(from: &Path, to: &Path) -> io::Result<()> {
    let dir = open_dir(to.parent().unwrap_or(Path::new("")))?;
    std::fs::rename(from, to)?;
    dir.sync_all()
}

#[cfg(unix)]
fn open_dir(dir: &Path) -> io::Result<File> {
    File::open(if dir.as_os_str().is_empty() { Path::new(".") } else { dir })
}

/// Only Unix opens a directory; NTFS journals its names.
#[cfg(not(unix))]
pub fn sync_dir(_dir: &Path) -> io::Result<()> {
    Ok(())
}

#[cfg(not(unix))]
fn rename_synced(from: &Path, to: &Path) -> io::Result<()> {
    std::fs::rename(from, to)
}
