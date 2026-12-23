//! Streams and the messages in them.

use arbitro_proto::error::ErrorCode;
use arbitro_proto::v2::cold::{
    CreateStream, DeleteMessage, DeleteStream, DrainSubject, GetStream, ListStreams, PurgeStream,
};

use crate::client::Client;
use crate::error::{ClientError, RequestResult};

impl Client {
    /// Create a stream. [`StreamBuilder`](crate::StreamBuilder) does the same
    /// with a name for every argument.
    ///
    /// One that is already there with the same filter gets these limits.
    ///
    /// With an `idempotency_window_ms`, a publish whose `msg_id` this stream
    /// saw within the window is refused with `IdempotencyDuplicate`. `0`: no
    /// publish is.
    #[allow(clippy::too_many_arguments)]
    pub async fn create_stream(
        &self,
        name: &[u8],
        filter: &[u8],
        max_msgs: u64,
        max_bytes: u64,
        max_age_secs: u64,
        replicas: u8,
        journal_kind: u8,
        retention: u8,
        discard: u8,
        idempotency_window_ms: u32,
    ) -> RequestResult {
        let body = CreateStream {
            name: name.to_vec(),
            filter: filter.to_vec(),
            max_msgs,
            max_bytes,
            max_age_secs,
            replicas,
            journal_kind,
            retention,
            discard,
            idempotency_window_ms,
        };
        self.inner.ask(&body).await
    }

    /// [`Client::create_stream`] that tells whether the stream is new.
    /// `Ok(false)`: it was there, and now has these limits. Two that create it
    /// at the same moment may both be told `true`.
    #[allow(clippy::too_many_arguments)]
    pub async fn upsert_stream(
        &self,
        name: &[u8],
        filter: &[u8],
        max_msgs: u64,
        max_bytes: u64,
        max_age_secs: u64,
        replicas: u8,
        journal_kind: u8,
        retention: u8,
        discard: u8,
        idempotency_window_ms: u32,
    ) -> Result<bool, ClientError> {
        let new = !self.stream_exists(name).await?;
        self.create_stream(
            name,
            filter,
            max_msgs,
            max_bytes,
            max_age_secs,
            replicas,
            journal_kind,
            retention,
            discard,
            idempotency_window_ms,
        )
        .await?;
        Ok(new)
    }

    pub async fn delete_stream(&self, name: &[u8]) -> RequestResult {
        let name = name.to_vec();
        self.inner.ask(&DeleteStream { name }).await
    }

    pub async fn get_stream(&self, name: &[u8]) -> RequestResult {
        let name = name.to_vec();
        self.inner.ask(&GetStream { name }).await
    }

    /// Is there a stream with this name? Any other error than
    /// `StreamNotFound` is an error here too.
    pub async fn stream_exists(&self, name: &[u8]) -> Result<bool, ClientError> {
        match self.get_stream(name).await {
            Ok(_) => Ok(true),
            Err(ClientError::Broker {
                code: ErrorCode::StreamNotFound,
            }) => Ok(false),
            Err(e) => Err(e),
        }
    }

    pub async fn list_streams(&self, offset: u32, limit: u32) -> RequestResult {
        self.inner.ask(&ListStreams { offset, limit }).await
    }

    /// Delete every message of a stream.
    pub async fn purge_stream(&self, name: &[u8]) -> RequestResult {
        let name = name.to_vec();
        self.inner.ask(&PurgeStream { name }).await
    }

    /// Delete the messages of a stream whose subject matches `subject`.
    pub async fn drain_subject(&self, name: &[u8], subject: &[u8]) -> RequestResult {
        let body = DrainSubject {
            name: name.to_vec(),
            subject: subject.to_vec(),
        };
        self.inner.ask(&body).await
    }

    /// Delete one message. The number in the reply is `1`, or `0` when there
    /// was none with this seq.
    pub async fn delete_message(&self, name: &[u8], seq: u64) -> RequestResult {
        let name = name.to_vec();
        self.inner.ask(&DeleteMessage { name, seq }).await
    }
}
