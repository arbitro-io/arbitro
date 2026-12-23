//! The two halves of a client's socket, plain TCP or TLS.

use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};
#[cfg(feature = "tls")]
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::TcpStream;
#[cfg(feature = "tls")]
use tokio_rustls::{server::TlsStream, TlsAcceptor};

use crate::config::Config;

/// SEC-2: a peer that never finishes its TLS handshake does not stay.
#[cfg(feature = "tls")]
const TLS_DEADLINE: Duration = Duration::from_secs(10);

/// **F36**: an enum and not a `dyn AsyncWrite`: no vtable per write.
pub enum ConnWriter {
    Plain(OwnedWriteHalf),
    #[cfg(feature = "tls")]
    Tls(tokio::io::WriteHalf<TlsStream<TcpStream>>),
}

/// **F36**: see [`ConnWriter`].
pub enum ConnReader {
    Plain(OwnedReadHalf),
    #[cfg(feature = "tls")]
    Tls(tokio::io::ReadHalf<TlsStream<TcpStream>>),
}

/// How the broker opens a connection it accepted.
pub(crate) struct Opener {
    #[cfg(feature = "tls")]
    tls: Option<TlsAcceptor>,
}

impl Opener {
    /// Asked for TLS and unable to do it: refuse, never serve cleartext.
    pub fn new(config: &Config) -> io::Result<Self> {
        let (cert, key) = match (&config.tls_cert, &config.tls_key) {
            (None, None) => {
                return Ok(Self {
                    #[cfg(feature = "tls")]
                    tls: None,
                })
            }
            (Some(cert), Some(key)) => (cert, key),
            _ => return Err(invalid("ARBITRO_TLS_CERT and ARBITRO_TLS_KEY go together")),
        };
        #[cfg(feature = "tls")]
        {
            let tls = super::tls::build_acceptor(cert, key).map_err(invalid)?;
            tracing::info!("TLS enabled");
            Ok(Self { tls: Some(tls) })
        }
        #[cfg(not(feature = "tls"))]
        Err(invalid(format!("this build has no 'tls' feature for {cert} and {key}")))
    }

    pub async fn open(&self, stream: TcpStream) -> io::Result<(ConnReader, ConnWriter)> {
        stream.set_nodelay(true)?;
        #[cfg(feature = "tls")]
        if let Some(tls) = &self.tls {
            let stream = tokio::time::timeout(TLS_DEADLINE, tls.accept(stream)).await??;
            let (reader, writer) = tokio::io::split(stream);
            return Ok((ConnReader::Tls(reader), ConnWriter::Tls(writer)));
        }
        let (reader, writer) = stream.into_split();
        Ok((ConnReader::Plain(reader), ConnWriter::Plain(writer)))
    }
}

fn invalid(e: impl ToString) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, e.to_string())
}

impl AsyncWrite for ConnWriter {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        match self.get_mut() {
            Self::Plain(w) => Pin::new(w).poll_write(cx, buf),
            #[cfg(feature = "tls")]
            Self::Tls(w) => Pin::new(w).poll_write(cx, buf),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Plain(w) => Pin::new(w).poll_flush(cx),
            #[cfg(feature = "tls")]
            Self::Tls(w) => Pin::new(w).poll_flush(cx),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Plain(w) => Pin::new(w).poll_shutdown(cx),
            #[cfg(feature = "tls")]
            Self::Tls(w) => Pin::new(w).poll_shutdown(cx),
        }
    }
}

impl AsyncRead for ConnReader {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Plain(r) => Pin::new(r).poll_read(cx, buf),
            #[cfg(feature = "tls")]
            Self::Tls(r) => Pin::new(r).poll_read(cx, buf),
        }
    }
}

/// A peer, and the broker's writing half of the connection to it.
#[cfg(test)]
pub(crate) async fn connected() -> (TcpStream, ConnWriter) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let connecting = TcpStream::connect(listener.local_addr().unwrap());
    let (peer, accepted) = tokio::join!(connecting, listener.accept());
    let (_, writer) = accepted.unwrap().0.into_split();
    (peer.unwrap(), ConnWriter::Plain(writer))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn half_a_tls_setup_is_not_cleartext() {
        let mut config = Config::default();
        assert!(Opener::new(&config).is_ok());
        config.tls_key = Some("key.pem".into());
        assert!(Opener::new(&config).is_err());
    }
}
