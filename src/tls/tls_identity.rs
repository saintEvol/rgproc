use rustls_pki_types::CertificateDer;
use rustls_pki_types::PrivateKeyDer;

use crate::tls::TlsError;
use crate::tls::cert_fingerprint::CertFingerprint;
use crate::tls::pem;

/// The certificate a node or a client presents, with its private key.
pub struct TlsIdentity {
    certificate: CertificateDer<'static>,
    key: PrivateKeyDer<'static>,
}

impl TlsIdentity {
    /// An identity read from a PEM certificate and a PEM private key.
    pub fn from_pem(certificate_pem: &str, key_pem: &str) -> Result<Self, TlsError> {
        let certificate = pem::certificates(certificate_pem)?.remove(0);
        let key = pem::private_key(key_pem)?;
        Ok(Self { certificate, key })
    }

    /// An identity from material that is already in DER form.
    pub fn new(certificate: CertificateDer<'static>, key: PrivateKeyDer<'static>) -> Self {
        Self { certificate, key }
    }

    /// The fingerprint other deployments list to trust this identity.
    pub fn fingerprint(&self) -> CertFingerprint {
        CertFingerprint::of(&self.certificate)
    }

    pub(crate) fn certificate(&self) -> &CertificateDer<'static> {
        &self.certificate
    }

    pub(crate) fn key(&self) -> &PrivateKeyDer<'static> {
        &self.key
    }
}

impl std::fmt::Debug for TlsIdentity {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // The private key never reaches a log.
        f.debug_struct("TlsIdentity")
            .field("fingerprint", &self.fingerprint())
            .finish()
    }
}
