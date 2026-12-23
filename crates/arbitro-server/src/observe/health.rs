//! `/health`: is the broker worth keeping. `/ready`: can it take work now.

use std::time::Duration;

use tokio::sync::watch;
use tokio::task::JoinSet;

use super::http::{get, serve, Answer};
use crate::shard::ShardRouter;

const LISTEN: &str = "ARBITRO_HEALTH_LISTEN";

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

/// Ask the broker that runs with the same environment: `--healthcheck`.
pub async fn check() -> Result<(), String> {
    let addr = std::env::var(LISTEN).unwrap_or_default();
    if addr.is_empty() {
        return Err(format!("{LISTEN} is not set, there is nobody to ask"));
    }
    get(&addr, "/health").await.map_err(|e| format!("{addr}: {e}"))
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
    // Not `join_all`: it panics when the runtime goes away under it.
    while let Some(answered) = probes.join_next().await {
        if !matches!(answered, Ok(true)) {
            return false;
        }
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::transport::ConnectionRegistry;
    use crate::Config;

    #[test]
    fn a_probe_ends_quietly_with_its_runtime() {
        for _ in 0..20 {
            let broker = tokio::runtime::Runtime::new().unwrap();
            let probes = broker.block_on(async {
                let config = Config { shard_count: 16, ..Config::default() };
                let router = ShardRouter::spawn(&config, &ConnectionRegistry::new(&config));
                let probe = |router: ShardRouter| async move { while ready(&router).await {} };
                (0..20).map(|_| tokio::spawn(probe(router.clone()))).collect::<Vec<_>>()
            });
            std::thread::sleep(Duration::from_millis(5));
            drop(broker);
            let after = tokio::runtime::Builder::new_current_thread().build().unwrap();
            for probe in probes {
                let ended = after.block_on(probe);
                assert!(!ended.is_err_and(|e| e.is_panic()));
            }
        }
    }

    #[tokio::test]
    async fn a_broker_without_its_shards_is_neither_alive_nor_ready() {
        let config = Config::default();
        let router = ShardRouter::spawn(&config, &ConnectionRegistry::new(&config));
        assert!(alive(&router) && ready(&router).await);
        router.shutdown().await;
        assert!(!alive(&router) && !ready(&router).await);
    }
}
