//! The log of the process: what gets into it, and in which format.

use std::io::IsTerminal;

use tracing_subscriber::fmt::layer;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::reload::{self, Handle};
use tracing_subscriber::util::SubscriberInitExt;
use tracing_subscriber::{EnvFilter, Layer, Registry};

use crate::config::env::Env;

/// Everything: a damaged segment is told by the store, not by the server.
const DEFAULT_FILTER: &str = "info";

pub struct Logging {
    pub filter: String,
    /// The variable it comes from, or "default".
    pub filter_source: &'static str,
    /// "json" or "text".
    pub format: &'static str,
    handle: Handle<EnvFilter, Registry>,
}

impl Logging {
    /// Log to stdout from here on, as `ARBITRO_LOG`, or else `RUST_LOG`, and
    /// `ARBITRO_LOG_FORMAT` say.
    pub fn start() -> Result<Self, String> {
        let mut env = Env::of_process();
        let format = env.read("ARBITRO_LOG_FORMAT", |format| match format {
            _ if format.eq_ignore_ascii_case("json") => Ok("json"),
            _ if format.eq_ignore_ascii_case("text") => Ok("text"),
            _ => Err(format!("{format:?} is not 'json' or 'text'")),
        });
        let format = format.unwrap_or("text");
        let (mut filter, mut filter_source) = (DEFAULT_FILTER.to_owned(), "default");
        for source in ["RUST_LOG", "ARBITRO_LOG"] {
            if let Some(set) = env.read(source, |set| parse(set).map(|_| set.to_owned())) {
                (filter, filter_source) = (set, source);
            }
        }
        env.finish()?;
        let (active, handle) = reload::Layer::new(parse(&filter)?);
        let lines = match format {
            "json" => layer().json().boxed(),
            // No colors into a file or a pipe.
            _ => layer().with_ansi(std::io::stdout().is_terminal()).boxed(),
        };
        tracing_subscriber::registry().with(active).with(lines).init();
        Ok(Self { filter, filter_source, format, handle })
    }

    /// SIGHUP turns the details of the broker on, and the next one off again.
    #[cfg(unix)]
    pub async fn change_on_hangup(self) {
        use tokio::signal::unix::{signal, SignalKind};
        let mut asked = match signal(SignalKind::hangup()) {
            Ok(asked) => asked,
            Err(e) => return tracing::warn!(error = %e, "SIGHUP will end the broker"),
        };
        let detailed = format!("{},arbitro_server=debug", self.filter);
        for filter in [&detailed, &self.filter].into_iter().cycle() {
            if asked.recv().await.is_none() {
                return;
            }
            let changed = parse(filter)
                .and_then(|active| self.handle.reload(active).map_err(|e| e.to_string()));
            match changed {
                Ok(()) => tracing::info!(%filter, "log filter changed"),
                Err(why) => tracing::warn!(why, %filter, "log filter not changed"),
            }
        }
    }
}

fn parse(filter: &str) -> Result<EnvFilter, String> {
    EnvFilter::try_new(filter).map_err(|e| format!("{filter:?}: {e}"))
}
