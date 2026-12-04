//! Reading PEM material.

use rustls_pki_types::CertificateDer;
use rustls_pki_types::PrivateKeyDer;

use crate::tls::TlsError;

/// Every certificate of a PEM document, in document order.
pub(crate) fn certificates(pem: &str) -> Result<Vec<CertificateDer<'static>>, TlsError> {
    let certificates = rustls_pemfile::certs(&mut pem.as_bytes())
        .collect::<Result<Vec<_>, _>>()
        .map_err(|error| TlsError::Pem(error.to_string()))?;
    if certificates.is_empty() {
        return Err(TlsError::NoCertificate);
    }
    Ok(certificates)
}

/// The first private key of a PEM document.
pub(crate) fn private_key(pem: &str) -> Result<PrivateKeyDer<'static>, TlsError> {
    rustls_pemfile::private_key(&mut pem.as_bytes())
        .map_err(|error| TlsError::Pem(error.to_string()))?
        .ok_or(TlsError::NoPrivateKey)
}
