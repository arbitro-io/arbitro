//! `/health`: is the broker worth keeping. `/ready`: can it take work now.

use std::time::Duration;

use tokio::sync::watch;
use tokio::task::JoinSet;

use super::http::{serve, Answer};
use crate::shard::ShardRouter;

/// Less than a request may take, or nobody hears that a shard is stuck.
const SHARD_DEADLINE: Duration = Duration::from_secs(2);

pub(crate) async fn listen(addr: String, router: ShardRouter, shutdown: watch::Receiver<bool>) {
    let answer = move |request: super::http::Request| {
        let router = router.clone();
        async move {
            match request.path() {
                "/health" | "" if alive(&router) => Answer::new("200 OK", "OK"),
                "/health" | "" => Answer::new("503 Service Unavailable", "NO"),
                "/ready" if ready(&router).await => Answer::new("200 OK", "READY"),
                "/ready" => Answer::new("503 Service Unavailable", "NOT READY"),
                _ => Answer::not_found(),
            }
        }
    };
    serve(addr, "/health and /ready", shutdown, answer).await;
}

/// A shard whose worker died only comes back with the broker.
fn alive(router: &ShardRouter) -> bool {
    (0..router.shard_count()).all(|i| router.shard(i).is_alive())
}

/// Every shard answers the cheapest question there is.
async fn ready(router: &ShardRouter) -> bool {
    let mut probes = JoinSet::new();
    for i in 0..router.shard_count() {
        let shard = router.shard(i).clone();
        probes.spawn(async move {
            let answer = tokio::time::timeout(SHARD_DEADLINE, shard.list_streams()).await;
            matches!(answer, Ok(Ok(_)))
        });
    }
    probes.join_all().await.into_iter().all(|answered| answered)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::transport::ConnectionRegistry;
    use crate::Config;

    #[tokio::test]
    async fn a_broker_without_its_shards_is_neither_alive_nor_ready() {
        let config = Config::default();
        let router = ShardRouter::spawn(&config, &ConnectionRegistry::new(&config));
        assert!(alive(&router) && ready(&router).await);
        router.shutdown().await;
        assert!(!alive(&router) && !ready(&router).await);
    }
}
