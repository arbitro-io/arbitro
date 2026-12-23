//! H15: `/metrics`, in the Prometheus text format.

use std::fmt::Write;
use std::sync::Arc;

use tokio::sync::watch;

use super::http::{serve, Answer, Request};
use super::survey::Survey;
use crate::auth::{AuthOutcome, Authenticator, Credentials, Permission};
use crate::shard::{ShardRouter, Traffic};
use crate::transport::ConnectionRegistry;

type Counter = (&'static str, &'static str, fn(&Traffic) -> u64);

const PER_SHARD: [Counter; 6] = [
    ("arbitro_publish_total", "Messages stored.", |t| t.published),
    ("arbitro_deliver_total", "Deliveries, redeliveries included.", |t| t.delivered),
    ("arbitro_ack_total", "Acks of a message in flight.", |t| t.acked),
    ("arbitro_ack_not_found_total", "Acks of nothing in flight.", |t| t.ack_not_found),
    ("arbitro_nack_total", "Nacks of a message in flight.", |t| t.nacked),
    ("arbitro_nack_not_found_total", "Nacks of nothing in flight.", |t| t.nack_not_found),
];

pub(crate) async fn listen(
    addr: String,
    router: ShardRouter,
    registry: ConnectionRegistry,
    authenticator: Arc<Authenticator>,
    shutdown: watch::Receiver<bool>,
) {
    let answer = move |request: Request| {
        let (router, registry) = (router.clone(), registry.clone());
        let authenticator = Arc::clone(&authenticator);
        async move {
            match request.path() {
                "/metrics" if allowed(&authenticator, &request) => Answer {
                    headers: "Content-Type: text/plain; version=0.0.4\r\n",
                    ..Answer::new("200 OK", text(&router, &registry).await)
                },
                "/metrics" => Answer {
                    headers: "WWW-Authenticate: Bearer\r\n",
                    ..Answer::new("401 Unauthorized", "")
                },
                _ => Answer::not_found(),
            }
        }
    };
    serve(addr, "/metrics", shutdown, answer).await;
}

/// `/metrics` needs what a client connection needs: on a broker with auth, a
/// bearer token of an identity holding `Admin` (a shared token has no per-user
/// policy and passes). With auth disabled it stays open.
fn allowed(authenticator: &Authenticator, request: &Request) -> bool {
    if !authenticator.requires_credentials() {
        return true;
    }
    let credentials = Credentials {
        token: request.bearer_token(),
    };
    match authenticator.authenticate(&credentials) {
        AuthOutcome::Allow(id) => id.has_permission(Permission::Admin),
        AuthOutcome::Deny(_) => false,
    }
}

async fn text(router: &ShardRouter, registry: &ConnectionRegistry) -> String {
    let survey = Survey::of(router).await;
    let shards: Vec<Traffic> = (0..router.shard_count()).map(|i| router.traffic(i)).collect();
    let mut out = String::with_capacity(4096);
    for (name, help, of) in PER_SHARD {
        declare(&mut out, name, "counter", help);
        for (shard, traffic) in shards.iter().enumerate() {
            let _ = writeln!(out, "{name}{{shard=\"{shard}\"}} {}", of(traffic));
        }
    }
    let connections = registry.active_count() as u64;
    let gauges = [
        ("arbitro_streams", "Streams.", survey.streams.len() as u64),
        ("arbitro_consumers", "Consumers.", survey.consumers as u64),
        ("arbitro_connections", "Client connections.", connections),
        ("arbitro_ack_pending", "Deliveries waiting for their ack.", survey.ack_pending),
    ];
    for (name, help, value) in gauges {
        declare(&mut out, name, "gauge", help);
        let _ = writeln!(out, "{name} {value}");
    }
    let name = "arbitro_silent_drops_conn_write";
    declare(&mut out, name, "counter", "Frames a slow connection had no room for.");
    let _ = writeln!(out, "{name} {}", registry.dropped_frames());
    out
}

fn declare(out: &mut String, name: &str, kind: &str, help: &str) {
    let _ = writeln!(out, "# HELP {name} {help}\n# TYPE {name} {kind}");
}
