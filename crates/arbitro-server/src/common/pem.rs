//! What TLS needs, for clients and between nodes alike.

use std::sync::Arc;

use tokio_rustls::rustls::crypto::{ring, CryptoProvider};
use tokio_rustls::rustls::pki_types::pem::PemObject;
use tokio_rustls::rustls::pki_types::{CertificateDer, PrivateKeyDer};

/// Named and not guessed: rustls panics when a dependency brings a second one.
pub(crate) fn provider() -> Arc<CryptoProvider> {
    Arc::new(ring::default_provider())
}

pub(crate) fn certs(path: &str) -> Result<Vec<CertificateDer<'static>>, String> {
    let read = CertificateDer::pem_file_iter(path).and_then(|certs| certs.collect());
    let certs: Vec<_> = read.map_err(|e| format!("certificates of {path}: {e}"))?;
    match certs.is_empty() {
        true => Err(format!("no certificate in {path}")),
        false => Ok(certs),
    }
}

pub(crate) fn key(path: &str) -> Result<PrivateKeyDer<'static>, String> {
    PrivateKeyDer::from_pem_file(path).map_err(|e| format!("private key of {path}: {e}"))
}
