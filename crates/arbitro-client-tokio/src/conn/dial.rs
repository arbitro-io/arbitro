//! Opening the socket: TCP, TLS on top when configured, one deadline for
//! both.

use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpStream;

use crate::config::ClientConfig;
use crate::error::ClientError;

pub(crate) type ReadHalf = Box<dyn AsyncRead + Unpin + Send>;
pub(crate) type WriteHalf = Box<dyn AsyncWrite + Unpin + Send>;

/// Dial the broker, or [`ClientError::Timeout`] after `connect_timeout`: a
/// peer that swallows packets would otherwise hold the attempt for as long
/// as the operating system retries, minutes on most.
pub(crate) async fn dial(cfg: &ClientConfig) -> Result<(ReadHalf, WriteHalf), ClientError> {
    tokio::time::timeout(cfg.connect_timeout, open(cfg))
        .await
        .map_err(|_| ClientError::Timeout)?
}

async fn open(cfg: &ClientConfig) -> Result<(ReadHalf, WriteHalf), ClientError> {
    let tcp = TcpStream::connect(&cfg.addr).await?;
    // The writer batches by itself; a small frame must not wait for an ACK.
    tcp.set_nodelay(true)?;

    #[cfg(feature = "tls")]
    if let Some(tls) = &cfg.tls {
        let stream = handshake(tls, tcp).await?;
        let (r, w) = tokio::io::split(stream);
        return Ok((Box::new(r), Box::new(w)));
    }

    let (r, w) = tcp.into_split();
    Ok((Box::new(r), Box::new(w)))
}

#[cfg(feature = "tls")]
async fn handshake(
    cfg: &crate::config::TlsConfig,
    tcp: TcpStream,
) -> Result<tokio_rustls::client::TlsStream<TcpStream>, ClientError> {
    let mut roots = rustls::RootCertStore::empty();
    roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    let mut config = rustls::ClientConfig::builder()
        .with_root_certificates(roots)
        .with_no_client_auth();
    if cfg.danger_accept_invalid_certs {
        config
            .dangerous()
            .set_certificate_verifier(std::sync::Arc::new(danger::NoCertVerifier));
    }

    let name = rustls::pki_types::ServerName::try_from(cfg.server_name.clone())
        .map_err(|_| ClientError::Tls("invalid server name".into()))?;
    tokio_rustls::TlsConnector::from(std::sync::Arc::new(config))
        .connect(name, tcp)
        .await
        .map_err(|e| ClientError::Tls(e.to_string()))
}

// ── TLS: danger_accept_invalid_certs verifier ─────────────────────────
#[cfg(feature = "tls")]
mod danger {
    /// Certificate verifier that accepts **any** server certificate.
    ///
    /// Only enabled when `TlsConfig::danger_accept_invalid_certs` is `true`
    /// — intended for development / testing with self-signed certs.
    #[derive(Debug)]
    pub(super) struct NoCertVerifier;

    impl rustls::client::danger::ServerCertVerifier for NoCertVerifier {
        fn verify_server_cert(
            &self,
            _end_entity: &rustls::pki_types::CertificateDer<'_>,
            _intermediates: &[rustls::pki_types::CertificateDer<'_>],
            _server_name: &rustls::pki_types::ServerName<'_>,
            _ocsp_response: &[u8],
            _now: rustls::pki_types::UnixTime,
        ) -> Result<rustls::client::danger::ServerCertVerified, rustls::Error> {
            Ok(rustls::client::danger::ServerCertVerified::assertion())
        }

        fn verify_tls12_signature(
            &self,
            _message: &[u8],
            _cert: &rustls::pki_types::CertificateDer<'_>,
            _dss: &rustls::DigitallySignedStruct,
        ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
            Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
        }

        fn verify_tls13_signature(
            &self,
            _message: &[u8],
            _cert: &rustls::pki_types::CertificateDer<'_>,
            _dss: &rustls::DigitallySignedStruct,
        ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
            Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
        }

        fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
            rustls::crypto::ring::default_provider()
                .signature_verification_algorithms
                .supported_schemes()
        }
    }
}
