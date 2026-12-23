//! L15: `SIGUSR1` writes down the state of the broker, as JSON.
#![cfg(unix)]

use std::fs::OpenOptions;
use std::io::{self, Write};
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use serde_json::json;
use tokio::signal::unix::Signal;
use tokio::sync::watch;

use super::summary::all_traffic;
use super::survey::Survey;
use crate::shard::ShardRouter;
use crate::transport::ConnectionRegistry;

/// Dump into `dir` each time `asked`, or into the log without one, until the
/// broker stops.
pub(crate) async fn on_signal(
    mut asked: Signal,
    dir: Option<PathBuf>,
    router: ShardRouter,
    registry: ConnectionRegistry,
    mut shutdown: watch::Receiver<bool>,
) {
    loop {
        tokio::select! {
            Some(()) = asked.recv() => {}
            _ = shutdown.changed() => return,
        }
        let ts_ms = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_millis();
        let state = state(ts_ms as u64, &router, &registry).await;
        let Some(dir) = &dir else {
            tracing::info!(%state, "SIGUSR1 diagnostic dump");
            continue;
        };
        let path = dir.join(format!("arbitro-dump-{}-{ts_ms}.json", std::process::id()));
        match write_new(&path, &state.to_string()) {
            Ok(()) => tracing::info!(path = %path.display(), "SIGUSR1 diagnostic dump written"),
            Err(e) => {
                tracing::warn!(path = %path.display(), error = %e, "SIGUSR1 dump write failed")
            }
        }
    }
}

/// SEC-9: for the broker's own user, and never over another file.
fn write_new(path: &Path, contents: &str) -> io::Result<()> {
    let mut options = OpenOptions::new();
    options.write(true).create_new(true).mode(0o600);
    options.open(path)?.write_all(contents.as_bytes())
}

async fn state(
    ts_ms: u64,
    router: &ShardRouter,
    registry: &ConnectionRegistry,
) -> serde_json::Value {
    let survey = Survey::of(router).await;
    let traffic = all_traffic(router);
    let per_stream = survey.streams.iter().map(|stream| {
        json!({
            "stream_id": stream.id,
            "messages": stream.stored.messages,
            "bytes": stream.stored.bytes,
        })
    });
    json!({
        "pid": std::process::id(),
        "ts_ms": ts_ms,
        "connections": registry.active_count(),
        "streams": survey.streams.len(),
        "consumers": survey.consumers,
        "stream_messages": survey.messages(),
        "stream_bytes": survey.bytes(),
        "publish_entries_accepted": traffic.published,
        "claim_entries_delivered": traffic.delivered,
        "ack_accepted": traffic.acked,
        "ack_not_found": traffic.ack_not_found,
        "nack_accepted": traffic.nacked,
        "nack_not_found": traffic.nack_not_found,
        "silent_drops": { "conn_write": registry.dropped_frames() },
        "per_stream": per_stream.collect::<Vec<_>>(),
    })
}
