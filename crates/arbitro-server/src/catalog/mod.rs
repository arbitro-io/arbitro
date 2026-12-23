//! The catalog: which streams and consumers there are.
//!
//! Every [`Change`] of it goes through [`apply`], whoever wants it: a client of
//! this broker or the cluster it is in. One at a time: the metadata log has
//! them in the order in which they took their ids, and the next start gives the
//! same ids again. Messages and progress are stored under them.

mod compaction;
mod consumers;
mod metadata_log;
pub(crate) mod progress;
mod records;
pub(crate) mod replay;
pub mod rules;
mod streams;

use arbitro_proto::error::ErrorCode;
use arbitro_proto::v2::cold::{CreateConsumer, CreateStream};
use serde::{Deserialize, Serialize};

pub(crate) use metadata_log::MetadataLog;

use crate::shard::ShardRouter;

/// By name, which is the same on every node of a cluster. Ids are not.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum Change {
    CreateStream(CreateStream),
    DeleteStream { name: Vec<u8> },
    CreateConsumer(CreateConsumer),
    DeleteConsumer { stream_id: u32, name: Vec<u8> },
}

/// What a change did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Applied {
    /// Of what was created: the wire id of a stream, the id of a consumer.
    pub id: u32,
    /// It was not there before.
    pub new: bool,
}

pub(crate) type Outcome = Result<Applied, ErrorCode>;

/// Carry out a change and write it down. An error means nothing changed.
pub(crate) async fn apply(router: &ShardRouter, change: &Change) -> Outcome {
    let mut log = router.catalog().lock().await;
    let done = match change {
        Change::CreateStream(asked) => streams::create(router, &mut log, asked).await,
        Change::DeleteStream { name } => streams::delete(router, &mut log, name, true).await,
        Change::CreateConsumer(asked) => consumers::create(router, &mut log, asked).await,
        Change::DeleteConsumer { stream_id, name } => {
            match consumers::find(router.names(), *stream_id, name) {
                Some((stream, id)) => consumers::delete(router, &mut log, stream, id).await,
                None => Err(ErrorCode::ConsumerNotFound),
            }
        }
    };
    router.invalidate_list_cache();
    done
}

/// Why a change does not happen when it could not be written down.
fn not_written(e: std::io::Error) -> ErrorCode {
    tracing::error!(error = %e, "the metadata log takes no more, refusing the change");
    ErrorCode::InternalError
}
