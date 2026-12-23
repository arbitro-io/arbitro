//! TLS for the clients.

use std::sync::Arc;

use tokio_rustls::rustls::ServerConfig;
use tokio_rustls::TlsAcceptor;

use crate::common::pem;

/// From the paths of two PEM files. The error says which one is wrong.
pub(super) fn build_acceptor(cert: &str, key: &str) -> Result<TlsAcceptor, String> {
    let config = ServerConfig::builder_with_provider(pem::provider())
        .with_safe_default_protocol_versions()
        .map_err(|e| e.to_string())?
        .with_no_client_auth()
        .with_single_cert(pem::certs(cert)?, pem::key(key)?)
        .map_err(|e| format!("{cert} with {key}: {e}"))?;
    Ok(TlsAcceptor::from(Arc::new(config)))
}
