//! `shards.toml`: with how many shards a data directory was written (M1).
//!
//! A stream is in shard `stream_id % shard_count`: with another count the
//! broker would look for every stream in the wrong place.

use std::io::{self, Write};
use std::path::Path;

use arbitro_store::replace_file;

const FILE: &str = "shards.toml";

/// `None`: there is no data yet.
pub(crate) fn stored(dir: &Path) -> io::Result<Option<usize>> {
    let path = dir.join(FILE);
    let contents = match std::fs::read_to_string(&path) {
        Ok(contents) => contents,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e),
    };
    let damaged = || io::Error::other(format!("{} does not say how many shards", path.display()));
    parse(&contents).filter(|&count| count > 0).ok_or_else(damaged).map(Some)
}

/// Write the marker of a new data directory, or check the one it has.
pub(crate) fn check(dir: &Path, shard_count: usize) -> io::Result<()> {
    std::fs::create_dir_all(dir)?;
    match stored(dir)? {
        Some(stored) if stored == shard_count => Ok(()),
        Some(stored) => Err(io::Error::other(format!(
            "the data was written with {stored} shards and the broker is set to {shard_count}"
        ))),
        None => {
            let path = dir.join(FILE);
            tracing::info!(shard_count, path = %path.display(), "shard count written down");
            replace_file(&path, |out| writeln!(out, "shard_count = {shard_count}"))
        }
    }
}

/// Other keys are for a later broker.
fn parse(contents: &str) -> Option<usize> {
    let mut keys = contents.lines().filter_map(|line| line.split_once('='));
    let (_, count) = keys.find(|(key, _)| key.trim() == "shard_count")?;
    count.trim().parse().ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Taken for a new directory it would be stamped with the count of today,
    /// and the streams looked for in the wrong shards.
    #[test]
    fn a_damaged_marker_is_not_a_new_directory() {
        let dir = tempfile::tempdir().unwrap();
        check(dir.path(), 4).unwrap();
        assert!(check(dir.path(), 8).is_err());
        for damaged in ["", "shard_count = ", "shard_count = 0\n"] {
            std::fs::write(dir.path().join(FILE), damaged).unwrap();
            let refused = check(dir.path(), 8).unwrap_err();
            assert!(refused.to_string().contains(FILE), "{refused}");
        }
    }
}
