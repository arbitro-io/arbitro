//! ArbitroServer — puts the broker together, starts it and stops it.
//!
//! What is stored comes back first, then the background tasks start, and only
//! then does anyone get to connect. It stops the other way round.

use std::io;
use std::path::Path;
use std::sync::Arc;

use tokio::net::TcpListener;
use tokio::sync::{mpsc, watch};
use tokio::task::{JoinHandle, JoinSet};
use tokio::time::{timeout_at, Instant};

use arbitro_proto::lifecycle::LifeCycle;

use crate::config::Config;
use crate::cron::{cron_loop, CronRegistry};
use crate::delayed::maturation;
use crate::observe::{health, metrics, summary};
use crate::persistence::command_log::SharedCommandLog;
use crate::persistence::cursor_persist::CursorPersister;
use crate::persistence::recovery::{rebuild_idempotency, ReplayApplier};
use crate::persistence::shard_marker;
use crate::shard::router::ShardRouter;
use crate::transport::connection::{Limits, Service};
use crate::transport::socket::Opener;
use crate::transport::{listener, ConnectionRegistry};

// Authentication lives in `crate::auth`. Re-exported here because these names
// were public from this module first.
pub use crate::auth::{AuthUser, Authenticator, Credentials, Identity, Permission};

/// The running server — owns the shard router, connection registry, and lifecycle services.
pub struct ArbitroServer {
    config: Config,
    server: ShardRouter,
    registry: ConnectionRegistry,
    services: Vec<Box<dyn LifeCycle>>,
    command_log: Option<SharedCommandLog>,
    listener: Option<TcpListener>,
}

/// What has to be over before the shards may stop, and what comes after.
struct Running {
    stop: watch::Sender<bool>,
    /// Ends when no connection may ask a shard for anything any more.
    busy: mpsc::Receiver<()>,
    background: JoinSet<()>,
    persisting: Option<JoinHandle<CursorPersister>>,
    /// Ends when every connection is over.
    accepting: JoinHandle<()>,
}

impl ArbitroServer {
    pub fn new(config: Config) -> Self {
        let registry = ConnectionRegistry::new(&config);
        let server = ShardRouter::spawn(&config, &registry);
        server.names().set_max_subscriptions_per_conn(config.max_subscriptions_per_conn);
        Self {
            config,
            server,
            services: vec![Box::new(registry.clone())],
            registry,
            command_log: None,
            listener: None,
        }
    }

    /// Register a lifecycle service. Called before `run()`.
    pub fn register(&mut self, service: Box<dyn LifeCycle>) {
        self.services.push(service);
    }

    /// Hand over a pre-bound accept socket, used instead of binding
    /// `config.listen_addr`: a port picked by the caller (typically via a `:0`
    /// bind) is never free for another process before the server has it.
    pub fn set_listener(&mut self, listener: TcpListener) {
        self.listener = Some(listener);
    }

    /// Set the shared command log for metadata persistence.
    /// Also registers it as a lifecycle service and wires it into the shard
    /// router so v2 dispatch records metadata mutations (create/delete
    /// stream/consumer) on the cold path.
    pub fn set_command_log(&mut self, log: SharedCommandLog) {
        self.server.set_command_log(log.clone());
        self.services.push(Box::new(log.clone()));
        self.command_log = Some(log);
    }

    /// Access the server configuration.
    pub fn config(&self) -> &Config {
        &self.config
    }

    /// Access the shard router.
    pub fn server(&self) -> &ShardRouter {
        &self.server
    }

    /// Access the connection registry.
    pub fn registry(&self) -> &ConnectionRegistry {
        &self.registry
    }

    /// Run the server — blocks until shutdown.
    pub async fn run(self) -> io::Result<()> {
        let (_tx, rx) = watch::channel(false);
        self.run_with_shutdown(rx).await
    }

    /// Run the server with an external shutdown signal.
    pub async fn run_with_shutdown(mut self, asked: watch::Receiver<bool>) -> io::Result<()> {
        // Before anything is touched: it may be set up wrong.
        let opener = Opener::new(&self.config)?;
        self.recover().await?;
        let listener = match self.listener.take() {
            Some(listener) => listener,
            None => TcpListener::bind(&self.config.listen_addr).await?,
        };
        tracing::info!(addr = %listener.local_addr()?, "listening");
        summary::log_start(&self.server).await;

        let running = self.start(listener, opener).await?;
        let why = asked_to_stop(asked).await?;
        tracing::info!(why, "shutting down");
        self.stop(running).await;
        tracing::info!("shutdown complete");
        Ok(())
    }

    /// Bring back everything that was stored, before anyone can publish.
    async fn recover(&mut self) -> io::Result<()> {
        if let Some(dir) = self.config.data_dir.as_deref() {
            shard_marker::check(Path::new(dir), self.config.shard_count)?;
        }
        self.server.open_stores()?;
        for service in &mut self.services {
            service.on_init();
        }
        if let Some(log) = &self.command_log {
            let mut applier = ReplayApplier::new(self.server.clone());
            // Without its streams a broker would hand their ids, and what is
            // stored under them, to new ones.
            let count = log.replay(&mut applier).inspect_err(|e| {
                tracing::error!(error = %e, "cannot read the metadata log");
            })?;
            applier.flush().await;
            tracing::debug!(count, "metadata replay complete");
        }
        // After the replay: there have to be streams to patch.
        for i in 0..self.server.shard_count() {
            let loaded = self.server.shard(i).load_stream_lifecycle().await;
            loaded.map_err(io::Error::other)??;
        }
        rebuild_idempotency(&self.server).await;
        maturation::restore(&self.server, &self.config)
    }

    async fn start(&mut self, listener: TcpListener, opener: Opener) -> io::Result<Running> {
        let (stop, stopping) = watch::channel(false);
        let authenticator = Arc::new(Authenticator::from_config(self.config.auth_token.clone()));
        if authenticator.requires_credentials() {
            tracing::info!(users = authenticator.user_count(), "authentication enabled");
        }
        let mut background = JoinSet::new();
        let crons = Arc::new(CronRegistry::new());
        background.spawn(cron_loop(Arc::clone(&crons), self.registry.clone(), stopping.clone()));
        background.spawn(maturation::run(self.server.clone(), stopping.clone()));
        self.observe(&mut background, &authenticator, &stopping)?;
        let persisting = self.command_log.as_ref().map(|log| {
            let names = Arc::clone(self.server.names());
            tokio::spawn(CursorPersister::new().run(names, log.clone(), stopping.clone()))
        });
        #[cfg(feature = "cluster")]
        let cluster = crate::cluster::boot::start(
            &self.config,
            &self.server,
            &mut background,
            &stopping,
        );
        let service = Service {
            router: self.server.clone(),
            registry: self.registry.clone(),
            crons,
            authenticator,
            #[cfg(feature = "cluster")]
            cluster: Arc::new(cluster.await?),
            limits: Limits::new(&self.config),
        };
        let max = self.config.max_connections as usize;
        let (working, busy) = mpsc::channel(1);
        let accepting = listener::run(listener, opener, service, max, stopping, working);
        Ok(Running {
            stop,
            busy,
            background,
            persisting,
            accepting: tokio::spawn(accepting),
        })
    }

    /// What the operator asked to be told.
    fn observe(
        &self,
        tasks: &mut JoinSet<()>,
        authenticator: &Arc<Authenticator>,
        stopping: &watch::Receiver<bool>,
    ) -> io::Result<()> {
        let config = &self.config;
        let parts = || (self.server.clone(), self.registry.clone(), stopping.clone());
        if !config.metrics_interval.is_zero() {
            let (router, registry, stop) = parts();
            tasks.spawn(summary::log_every(config.metrics_interval, router, registry, stop));
        }
        if let Some(addr) = config.health_listen.clone() {
            let (router, _, stop) = parts();
            tasks.spawn(health::listen(addr, router, stop));
        }
        if let Some(addr) = config.metrics_listen.clone() {
            let (router, registry, stop) = parts();
            tasks.spawn(metrics::listen(addr, router, registry, Arc::clone(authenticator), stop));
        }
        #[cfg(unix)]
        {
            use tokio::signal::unix::{signal, SignalKind};
            let dir = config.data_dir.as_ref().map(Into::into);
            let (router, registry, stop) = parts();
            let asked = signal(SignalKind::user_defined1())?;
            tasks.spawn(crate::observe::dump::on_signal(asked, dir, router, registry, stop));
        }
        Ok(())
    }

    async fn stop(mut self, running: Running) {
        let Running {
            stop,
            mut busy,
            mut background,
            persisting,
            mut accepting,
        } = running;
        stop.send_replace(true);
        let deadline = Instant::now() + self.config.shutdown_timeout;
        let quiet = async {
            while busy.recv().await.is_some() {}
            while background.join_next().await.is_some() {}
        };
        if timeout_at(deadline, quiet).await.is_err() {
            tracing::warn!("not everything was over in time, going on without it");
            accepting.abort();
            background.abort_all();
        }
        self.server.shutdown().await;
        self.persist_progress(persisting).await;
        // Somebody slow may still be reading what was left for it.
        if timeout_at(deadline, &mut accepting).await.is_err() {
            accepting.abort();
        }
        for service in &mut self.services {
            service.on_shutdown();
        }
    }

    /// A7: a restart goes on exactly where the shards put everybody down.
    async fn persist_progress(&mut self, persisting: Option<JoinHandle<CursorPersister>>) {
        let (Some(persisting), Some(log)) = (persisting, &self.command_log) else {
            return;
        };
        match persisting.await {
            Ok(mut persister) => {
                let records = persister.persist_changed(self.server.names(), log);
                tracing::debug!(records, "final consumer-cursor flush");
            }
            Err(e) => tracing::error!(error = %e, "consumer progress is as old as its last sweep"),
        }
    }
}

/// Returns who asked: the system, or whoever runs this one as a library.
async fn asked_to_stop(mut asked: watch::Receiver<bool>) -> io::Result<&'static str> {
    #[cfg(unix)]
    let mut signals = {
        use tokio::signal::unix::{signal, SignalKind};
        signal(SignalKind::terminate())?
    };
    #[cfg(unix)]
    let terminated = signals.recv();
    #[cfg(not(unix))]
    let terminated = std::future::pending::<()>();
    Ok(tokio::select! {
        _ = asked.changed() => "asked to",
        _ = tokio::signal::ctrl_c() => "SIGINT",
        _ = terminated => "SIGTERM",
    })
}
