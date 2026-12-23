//! Takes the requests of a service and answers them.

use std::sync::Arc;

use tracing::warn;

use super::handlers::Handlers;
use super::{names, Request};
use crate::consume::message::Message;
use crate::error::ClientError;
use crate::workers::{call, RETRY_MS};

pub(super) struct Worker {
    pub service: String,
    pub handlers: Arc<Handlers>,
}

impl Worker {
    pub async fn handle(self: Arc<Self>, msg: Message) {
        match self.answer(&msg).await {
            Ok(()) => msg.ack(),
            Err(why) => {
                warn!(service = self.service, seq = msg.seq, why, "again later");
                msg.nack_delay(RETRY_MS);
            }
        }
    }

    async fn answer(&self, msg: &Message) -> Result<(), String> {
        let method = msg.subject().strip_prefix(names::methods(&self.service).as_bytes());
        let Some(run) = method.and_then(|method| self.handlers.find(method)) else {
            // Another instance may have it.
            return Err(format!("no handler for {}", String::from_utf8_lossy(msg.subject())));
        };
        let reply = call(&run, Request::of(msg)).await?;
        if reply.is_empty() || !msg.has_reply_to() {
            return Ok(());
        }
        match msg.reply(&reply).await {
            // It would be the same the next time.
            Err(ClientError::NoReplyAddress) => {
                warn!(service = self.service, seq = msg.seq, "nobody can read the reply address");
                Ok(())
            }
            sent => sent.map_err(|e| format!("reply not sent: {e}")),
        }
    }
}
