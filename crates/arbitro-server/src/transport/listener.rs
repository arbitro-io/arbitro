//! The accept loop. It holds the task of every connection.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use tokio::io::AsyncWriteExt;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, watch};
use tokio::task::JoinSet;
use zerocopy::IntoBytes;

use arbitro_proto::error::ErrorCode;
use arbitro_proto::v2::egress::rep_frame::RepErrFrame;

use crate::transport::connection::{serve, Service};
use crate::transport::socket::Opener;

/// Accept until the broker stops, then wait for every connection to be over.
/// `busy` is held for as long as one of them may ask something of the shards.
pub(crate) async fn run(
    listener: TcpListener,
    opener: Opener,
    service: Service,
    max_connections: usize,
    mut stop: watch::Receiver<bool>,
    busy: mpsc::Sender<()>,
) {
    let (opener, service) = (Arc::new(opener), Arc::new(service));
    let mut connections = JoinSet::new();
    loop {
        let accepted = tokio::select! {
            biased;
            _ = stop.changed() => break,
            Some(ended) = connections.join_next() => {
                log_panic(ended);
                continue;
            }
            accepted = listener.accept() => accepted,
        };
        match accepted {
            Ok((stream, addr)) if connections.len() >= max_connections => {
                tracing::warn!(%addr, "max connections reached, rejecting");
                reject(stream).await;
            }
            Ok((stream, addr)) => {
                let (opener, service) = (Arc::clone(&opener), Arc::clone(&service));
                let (stop, busy) = (stop.clone(), busy.clone());
                connections.spawn(async move {
                    if let Some(halves) = open(&opener, stream, addr).await {
                        serve(halves, service, stop, busy).await;
                    }
                });
            }
            Err(e) => {
                tracing::error!(error = %e, "accept failed");
                // ROB-2: out of file descriptors it fails again at once.
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
    }
    drop((listener, busy));
    while let Some(ended) = connections.join_next().await {
        log_panic(ended);
    }
}

/// SEC-2: in the connection's own task, a slow handshake holds nobody else.
async fn open(
    opener: &Opener,
    stream: TcpStream,
    addr: SocketAddr,
) -> Option<(super::socket::ConnReader, super::socket::ConnWriter)> {
    let opened = opener.open(stream).await;
    opened.inspect_err(|e| tracing::warn!(%addr, error = %e, "cannot open the connection")).ok()
}

async fn reject(mut stream: TcpStream) {
    let frame = RepErrFrame::new(0, 0, ErrorCode::InternalError.as_u16());
    if let Err(e) = stream.write_all(frame.as_bytes()).await {
        tracing::debug!(error = %e, "the rejected peer had left already");
    }
}

fn log_panic(ended: Result<(), tokio::task::JoinError>) {
    if let Err(e) = ended {
        tracing::error!(error = %e, "the task of a connection died");
    }
}
