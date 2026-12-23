//! `shards.toml`: with how many shards a data directory was written (M1).
//!
//! A stream is in shard `stream_id % shard_count`: with another count the
//! broker would look for every stream in the wrong place.

use std::io;
use std::path::Path;

const FILE: &str = "shards.toml";

/// `None`: there is no data yet.
pub(crate) fn stored(dir: &Path) -> io::Result<Option<usize>> {
    match std::fs::read_to_string(dir.join(FILE)) {
        Ok(contents) => Ok(parse(&contents)),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e),
    }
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
            std::fs::write(&path, format!("shard_count = {shard_count}\n"))
        }
    }
}

/// Other keys are for a later broker.
fn parse(contents: &str) -> Option<usize> {
    let mut keys = contents.lines().filter_map(|line| line.split_once('='));
    let (_, count) = keys.find(|(key, _)| key.trim() == "shard_count")?;
    count.trim().parse().ok()
}
