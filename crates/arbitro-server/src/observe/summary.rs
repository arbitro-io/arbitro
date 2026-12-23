//! The state of the broker in its own log.

use std::time::Duration;

use tokio::sync::watch;

use super::survey::Survey;
use crate::shard::{ShardRouter, Traffic};
use crate::transport::ConnectionRegistry;

/// What the broker starts with, so that a restart that lost something shows.
pub(crate) async fn log_start(router: &ShardRouter) {
    let survey = Survey::of(router).await;
    for stream in &survey.streams {
        tracing::info!(
            stream = %String::from_utf8_lossy(&stream.name),
            stream_id = stream.id,
            messages = stream.stored.messages,
            bytes = stream.stored.bytes,
            "stream ready",
        );
    }
    tracing::info!(
        streams = survey.streams.len(),
        consumers = survey.consumers,
        messages = survey.messages(),
        bytes = survey.bytes(),
        "broker state ready",
    );
}

/// One line every `interval`, until the broker stops: what it holds, and what
/// went through it since the last one.
pub(crate) async fn log_every(
    interval: Duration,
    router: ShardRouter,
    registry: ConnectionRegistry,
    mut shutdown: watch::Receiver<bool>,
) {
    let mut ticker = tokio::time::interval(interval);
    // The first tick is now.
    ticker.tick().await;
    let mut earlier = all_traffic(&router);
    let mut earlier_dropped = registry.dropped_frames();
    loop {
        tokio::select! {
            _ = ticker.tick() => {}
            _ = shutdown.changed() => return,
        }
        let survey = Survey::of(&router).await;
        let traffic = all_traffic(&router);
        let recent = traffic.since(earlier);
        let dropped = registry.dropped_frames();
        tracing::info!(
            interval_s = interval.as_secs(),
            connections = registry.active_count(),
            streams = survey.streams.len(),
            consumers = survey.consumers,
            consumers_paused = survey.paused,
            ack_pending = survey.ack_pending,
            max_ack_pending = survey.max_ack_pending,
            stream_messages = survey.messages(),
            stream_bytes = survey.bytes(),
            published = recent.published,
            delivered = recent.delivered,
            acked = recent.acked,
            nacked = recent.nacked,
            drop_conn_write = dropped - earlier_dropped,
            "metrics",
        );
        (earlier, earlier_dropped) = (traffic, dropped);
    }
}

pub(super) fn all_traffic(router: &ShardRouter) -> Traffic {
    (0..router.shard_count()).map(|shard| router.traffic(shard)).sum()
}
