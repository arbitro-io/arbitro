//! What runs here, in a box: printed once at the start.
//!
//! In ASCII without color, so that it looks the same in every log. It shows no
//! secret: of the token and the key only that there is one.

use crate::config::{Config, FsyncPolicy};
use crate::logging::Logging;

/// Of the name of a section.
const SECTION_WIDTH: usize = 8;
/// Of a label with the dots after it.
const LABEL_WIDTH: usize = 21;
/// The box grows with its longest line.
const MIN_WIDTH: usize = 68;

const LOGO: [&str; 5] = [
    r"            _     _ _",
    r"  __ _ _ __| |__ (_) |_ _ __ ___",
    r" / _` | '__| '_ \| | __| '__/ _ \",
    r"| (_| | |  | |_) | | |_| | | (_) |",
    r" \__,_|_|  |_.__/|_|\__|_|  \___/",
];

/// What the [`Config`] does not know.
pub struct BannerContext {
    pub version: &'static str,
    pub pid: u32,
    pub release_build: bool,
    /// Cargo features of this build.
    pub features: Vec<&'static str>,
    /// The filter, and where it comes from.
    pub log_filter: String,
    /// "json" or "text".
    pub log_format: &'static str,
}

impl BannerContext {
    pub fn new(logging: &Logging) -> Self {
        let features = [
            ("tls", cfg!(feature = "tls")),
            ("cluster", cfg!(feature = "cluster")),
            ("cluster-tls", cfg!(feature = "cluster-tls")),
            ("lifecycle_trace", cfg!(feature = "lifecycle_trace")),
        ];
        Self {
            version: env!("CARGO_PKG_VERSION"),
            pid: std::process::id(),
            release_build: !cfg!(debug_assertions),
            features: features.into_iter().filter(|(_, built)| *built).map(|(f, _)| f).collect(),
            log_filter: format!("{}  ({})", logging.filter, logging.filter_source),
            log_format: logging.format,
        }
    }
}

/// Without a newline at the end.
pub fn render(config: &Config, context: &BannerContext) -> String {
    let (head, body) = (head(context), body(config, context));
    let widths = head.iter().chain(&body).map(|line| line.chars().count());
    let width = widths.max().unwrap_or(0).max(MIN_WIDTH);
    let border = format!("+{}+", "-".repeat(width + 2));
    let boxed = |lines: Vec<String>| {
        let lines = lines.iter().map(|line| format!("| {line:<width$} |\n"));
        lines.collect::<String>()
    };
    format!("{border}\n{}{border}\n{}{border}", boxed(head), boxed(body))
}

fn head(context: &BannerContext) -> Vec<String> {
    let build = if context.release_build { "release" } else { "debug" };
    let features = match context.features.is_empty() {
        true => "(none)".to_owned(),
        false => context.features.join(", "),
    };
    let beside = [
        String::new(),
        format!("arbitro-server v{}", context.version),
        format!("{build} build  --  pid {}", context.pid),
        format!("features: {features}"),
        "high-performance message broker".to_owned(),
    ];
    let lines = LOGO.iter().zip(beside).map(|(logo, beside)| format!("  {logo:<36}{beside}"));
    let mut head = vec![String::new()];
    head.extend(lines);
    head.push(String::new());
    head
}

/// `label ........ value`
fn row(label: &str, value: impl std::fmt::Display) -> String {
    let label = format!("{label} ");
    format!("{label:.<LABEL_WIDTH$} {value}")
}

fn body(config: &Config, context: &BannerContext) -> Vec<String> {
    let sections = [
        ("network", network(config)),
        ("storage", storage(config)),
        ("engine", engine(config)),
        ("cluster", cluster(config)),
        ("security", vec![row("auth", auth(config))]),
        ("logging", vec![row("filter", &context.log_filter), row("format", context.log_format)]),
    ];
    let mut body = vec![String::new()];
    for (section, rows) in sections {
        for (i, row) in rows.into_iter().enumerate() {
            let section = if i == 0 { section } else { "" };
            body.push(format!("  {section:<SECTION_WIDTH$}  {row}"));
        }
        body.push(String::new());
    }
    body
}

fn network(config: &Config) -> Vec<String> {
    let mut rows = vec![row("listen", &config.listen_addr)];
    rows.push(match &config.tls_cert {
        Some(cert) => row("tls", format!("on  (cert: {cert})")),
        None => row("tls", "off  (plaintext TCP)"),
    });
    let health = config.health_listen.iter().map(|addr| row("health", addr));
    let metrics = config.metrics_listen.iter().map(|addr| row("metrics", addr));
    rows.extend(health.chain(metrics));
    rows.push(row("max frame", human_bytes(config.max_frame_size)));
    rows.push(row("max connections", config.max_connections));
    rows.push(match config.max_ops_per_sec {
        0 => row("rate limit", "unlimited"),
        limit => row("rate limit", format!("{limit} frames/sec per conn")),
    });
    rows
}

fn storage(config: &Config) -> Vec<String> {
    let Some(dir) = &config.data_dir else {
        return vec![row("data dir", "in-memory (no persistence)")];
    };
    let fsync = match config.fsync_policy {
        FsyncPolicy::Every => "every (fdatasync per write)",
        FsyncPolicy::None => "none (batched flush)",
    };
    vec![row("data dir", dir), row("fsync", fsync)]
}

fn engine(config: &Config) -> Vec<String> {
    let buffer = format!("{} frames per conn", config.write_buffer_cap);
    vec![row("shards", config.shard_count), row("write buffer", buffer)]
}

fn cluster(config: &Config) -> Vec<String> {
    if config.cluster_peers.is_empty() {
        return vec![row("mode", "standalone")];
    }
    let mut rows = vec![
        row("mode", "clustered (raft)"),
        row("node id", config.cluster_node_id),
        row("raft listen", &config.cluster_listen),
        row("peers", config.cluster_peers.len()),
    ];
    rows.extend(config.cluster_peers.iter().map(|(id, addr)| {
        let this = if *id == config.cluster_node_id { "  (this node)" } else { "" };
        format!("  - {id}@{addr}{this}")
    }));
    rows
}

fn auth(config: &Config) -> String {
    match (&config.auth_token, config.auth_users.len()) {
        (None, 0) => "disabled (open access)".into(),
        (Some(_), 0) => "token required".into(),
        (_, users) => format!("token required  ({users} users)"),
    }
}

/// Exact MiB or KiB when round, bytes otherwise.
fn human_bytes(n: usize) -> String {
    match n {
        n if n > 0 && n.is_multiple_of(1 << 20) => format!("{} MiB", n >> 20),
        n if n > 0 && n.is_multiple_of(1 << 10) => format!("{} KiB", n >> 10),
        n => format!("{n} bytes"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::parse_users;

    fn shown(config: &Config) -> String {
        let context = BannerContext {
            version: "9.9.9",
            pid: 4242,
            release_build: true,
            features: vec!["tls"],
            log_filter: "info  (default)".to_owned(),
            log_format: "text",
        };
        let banner = render(config, &context);
        let widths: Vec<_> = banner.lines().map(|line| line.chars().count()).collect();
        assert!(widths.windows(2).all(|w| w[0] == w[1]), "ragged box:\n{banner}");
        banner
    }

    #[test]
    fn a_broker_alone() {
        let banner = shown(&Config::default().data_dir("./data"));
        for part in [
            "arbitro-server v9.9.9",
            "release build  --  pid 4242",
            "features: tls",
            "listen .............. 0.0.0.0:9898",
            "plaintext TCP",
            "64 MiB",
            "./data",
            "none (batched flush)",
            "standalone",
            "disabled (open access)",
            "info  (default)",
            "text",
        ] {
            assert!(banner.contains(part), "missing {part:?} in:\n{banner}");
        }
    }

    #[test]
    fn without_a_data_dir_there_is_nothing_to_sync() {
        let banner = shown(&Config::default());
        assert!(banner.contains("in-memory (no persistence)") && !banner.contains("fsync"));
    }

    #[test]
    fn a_cluster_and_where_it_is_watched() {
        let banner = shown(&Config {
            cluster_peers: vec![(1, "10.0.0.1:9900".into()), (2, "10.0.0.2:9900".into())],
            cluster_node_id: 2,
            health_listen: Some("0.0.0.0:9090".into()),
            metrics_listen: Some("0.0.0.0:9091".into()),
            ..Default::default()
        });
        for part in ["- 1@10.0.0.1:9900 ", "- 2@10.0.0.2:9900  (this node)", ":9090", ":9091"] {
            assert!(banner.contains(part), "missing {part:?} in:\n{banner}");
        }
        assert!(!banner.contains("standalone"));
    }

    #[test]
    fn no_secret_is_shown() {
        let banner = shown(&Config {
            auth_token: Some("s3cret-token".into()),
            auth_users: parse_users("alice:s3cret-too:publish").unwrap(),
            tls_cert: Some("/etc/arbitro/cert.pem".into()),
            tls_key: Some("/etc/arbitro/key.pem".into()),
            ..Default::default()
        });
        assert!(banner.contains("token required  (1 users)"));
        assert!(banner.contains("/etc/arbitro/cert.pem"));
        assert!(!banner.contains("s3cret") && !banner.contains("key.pem"));
    }

    #[test]
    fn human_bytes_formats() {
        assert_eq!(human_bytes(64 * 1024 * 1024), "64 MiB");
        assert_eq!(human_bytes(512 * 1024), "512 KiB");
        assert_eq!(human_bytes(1000), "1000 bytes");
    }
}
