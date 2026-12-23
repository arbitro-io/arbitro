//! Reading the metadata log back when the broker starts.

use std::io;
use std::path::Path;

use super::records::{self, Record};
use super::{consumers, streams, MetadataLog};
use crate::config::FsyncPolicy;
use crate::persistence::command_log::CommandLog;
use crate::shard::ShardRouter;

/// Bring back what the log at `path` says and go on writing it.
///
/// An error stops the start: without one of its streams a broker would hand the
/// id, and what is stored under it, to the next one.
pub(crate) async fn run(router: &ShardRouter, path: &Path, policy: FsyncPolicy) -> io::Result<()> {
    let mut file = CommandLog::open_with_policy(path, policy)?;
    let mut commands = file.commands(records::is_progress)?;
    let mut log = router.catalog().lock().await;
    while let Some(command) = commands.next()? {
        if let Err(why) = restore(router, &mut log, command).await {
            tracing::warn!(why, "a record of the metadata log is left out");
        }
    }
    file.cut_after(commands.end())?;
    let (streams, consumers) = log.counts();
    log.attach(file, router.names());
    tracing::info!(streams, consumers, "recovery complete");
    Ok(())
}

async fn restore(
    router: &ShardRouter,
    log: &mut MetadataLog,
    command: &[u8],
) -> Result<(), String> {
    let names = router.names();
    match records::read(command).ok_or("broken, or written by a newer broker")? {
        Record::CreateStream(asked) => {
            let id = streams::restore(router, &asked).await?;
            log.stream_created(id, command.to_vec()).map_err(|e| e.to_string())
        }
        Record::DeleteStream { name } => {
            // What is stored under its id may be of a later stream.
            let deleted = streams::delete(router, log, &name, false).await;
            deleted.map(drop).map_err(|why| format!("deleting a stream: {why:?}"))
        }
        Record::CreateConsumer(asked) => {
            let id = consumers::restore(router, &asked).await.map_err(|why| {
                format!("consumer {}: {why}", String::from_utf8_lossy(&asked.name))
            })?;
            log.consumer_created(id, command.to_vec()).map_err(|e| e.to_string())
        }
        Record::DeleteConsumer(id) => {
            let stream = names.consumer_stream(id).ok_or("deleting a consumer: not there")?;
            let deleted = consumers::delete(router, log, stream, id).await;
            deleted.map(drop).map_err(|why| format!("deleting a consumer: {why:?}"))
        }
        // At once: later its id may be that of another consumer.
        Record::Progress { consumer, slice, done } => {
            names.restore_consumer_progress(consumer, slice, done);
            Ok(())
        }
    }
}
