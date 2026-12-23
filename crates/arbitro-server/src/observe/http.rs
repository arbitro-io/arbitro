//! As much of HTTP as a probe or a scraper needs: one GET, one answer.

use std::future::Future;
use std::io;
use std::sync::Arc;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{watch, Semaphore};

/// Requests one endpoint serves at the same time; the rest are hung up on.
const MAX_IN_FLIGHT: usize = 64;

const MAX_HEAD_BYTES: usize = 2048;

const HEAD_DEADLINE: Duration = Duration::from_secs(2);

/// For the whole request: a client that stops reading cannot stay.
const REQUEST_DEADLINE: Duration = Duration::from_secs(5);

/// The request line and the headers, as they came.
pub(super) struct Request(Vec<u8>);

impl Request {
    /// "" if there is none.
    pub fn path(&self) -> &str {
        let line = self.0.split(|&b| b == b'\n').next().unwrap_or_default();
        let path = line.split(|&b| b == b' ').nth(1).unwrap_or_default();
        std::str::from_utf8(path).unwrap_or_default()
    }

    /// The token of its `Authorization: Bearer <token>` header.
    pub fn bearer_token(&self) -> Option<&[u8]> {
        const PREFIX: &[u8] = b"authorization: bearer ";
        self.0.split(|&b| b == b'\n').find_map(|line| {
            let (name, token) = line.trim_ascii_end().split_at_checked(PREFIX.len())?;
            name.eq_ignore_ascii_case(PREFIX).then_some(token)
        })
    }
}

pub(super) struct Answer {
    pub status: &'static str,
    /// Each ends in `\r\n`.
    pub headers: &'static str,
    pub body: String,
}

impl Answer {
    pub fn new(status: &'static str, body: impl Into<String>) -> Self {
        Self {
            status,
            headers: "",
            body: body.into(),
        }
    }

    pub fn not_found() -> Self {
        Self::new("404 Not Found", "not found")
    }
}

/// Answer requests on `addr` until the broker stops.
pub(super) async fn serve<F, A>(
    addr: String,
    what: &'static str,
    mut shutdown: watch::Receiver<bool>,
    answer: F,
) where
    F: Fn(Request) -> A + Clone + Send + 'static,
    A: Future<Output = Answer> + Send + 'static,
{
    let listener = match TcpListener::bind(&addr).await {
        Ok(listener) => listener,
        Err(e) => return tracing::error!(%addr, error = %e, "cannot listen for {what}"),
    };
    tracing::info!(%addr, "listening for {what}");
    let in_flight = Arc::new(Semaphore::new(MAX_IN_FLIGHT));
    loop {
        let accepted = tokio::select! {
            _ = shutdown.changed() => return,
            accepted = listener.accept() => accepted,
        };
        let socket = match accepted {
            Ok((socket, _)) => socket,
            Err(e) => {
                tracing::warn!(error = %e, "accept failed for {what}");
                // ROB-2: out of file descriptors it fails again at once.
                tokio::time::sleep(Duration::from_millis(100)).await;
                continue;
            }
        };
        let Ok(permit) = Arc::clone(&in_flight).try_acquire_owned() else {
            continue;
        };
        let answer = answer.clone();
        tokio::spawn(async move {
            let _permit = permit;
            let served = tokio::time::timeout(REQUEST_DEADLINE, respond(socket, answer)).await;
            if !matches!(served, Ok(Ok(()))) {
                tracing::debug!(?served, "a request for {what} was not answered");
            }
        });
    }
}

async fn respond<F, A>(mut socket: TcpStream, answer: F) -> io::Result<()>
where
    F: Fn(Request) -> A,
    A: Future<Output = Answer>,
{
    let mut head = Vec::with_capacity(MAX_HEAD_BYTES);
    // What came in time is answered: it may be a bare "GET /health".
    let _ = tokio::time::timeout(HEAD_DEADLINE, read_head(&mut socket, &mut head)).await;
    let Answer {
        status,
        headers,
        body,
    } = answer(Request(head)).await;
    let len = body.len();
    let response = format!(
        "HTTP/1.1 {status}\r\n{headers}Content-Length: {len}\r\nConnection: close\r\n\r\n{body}"
    );
    socket.write_all(response.as_bytes()).await?;
    socket.shutdown().await
}

/// Is the answer to a GET a 200? An error says what came instead.
pub(super) async fn get(addr: &str, path: &str) -> io::Result<()> {
    let asked = async {
        let mut socket = TcpStream::connect(addr).await?;
        socket.write_all(format!("GET {path} HTTP/1.1\r\n\r\n").as_bytes()).await?;
        let mut answer = Vec::new();
        socket.take(MAX_HEAD_BYTES as u64).read_to_end(&mut answer).await?;
        let status = answer.split(|&b| b == b'\r').next().unwrap_or_default();
        match status {
            b"HTTP/1.1 200 OK" => Ok(()),
            other => Err(io::Error::other(String::from_utf8_lossy(other).into_owned())),
        }
    };
    tokio::time::timeout(REQUEST_DEADLINE, asked).await?
}

async fn read_head(socket: &mut TcpStream, head: &mut Vec<u8>) -> io::Result<()> {
    let mut limited = socket.take(MAX_HEAD_BYTES as u64);
    while !head.windows(4).any(|w| w == b"\r\n\r\n") {
        if limited.read_buf(head).await? == 0 {
            break;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::Request;

    #[test]
    fn a_request_has_a_path_and_maybe_a_token() {
        let request = |head: &str| Request(head.as_bytes().to_vec());
        let full = request("GET /metrics HTTP/1.1\r\nHost: a\r\nAUTHORIZATION: Bearer t0k\r\n\r\n");
        assert_eq!((full.path(), full.bearer_token()), ("/metrics", Some(&b"t0k"[..])));
        let bare = request("GET /health");
        assert_eq!((bare.path(), bare.bearer_token()), ("/health", None));
        assert_eq!(request("").path(), "");
    }
}
