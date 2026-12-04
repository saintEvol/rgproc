use std::collections::BTreeSet;

use rustls_pki_types::CertificateDer;

use crate::tls::TlsError;
use crate::tls::cert_fingerprint::CertFingerprint;
use crate::tls::pem;

/// The certificates a deployment trusts: exactly these, and no other.
#[derive(Debug, Clone, Default)]
pub struct TlsTrust {
    fingerprints: BTreeSet<CertFingerprint>,
}

impl TlsTrust {
    /// Trust every certificate of a PEM document.
    pub fn from_pem(pem: &str) -> Result<Self, TlsError> {
        let fingerprints = pem::certificates(pem)?
            .iter()
            .map(CertFingerprint::of)
            .collect();
        Ok(Self { fingerprints })
    }

    /// Trust the certificates with these fingerprints.
    pub fn of(fingerprints: impl IntoIterator<Item = CertFingerprint>) -> Self {
        Self {
            fingerprints: fingerprints.into_iter().collect(),
        }
    }

    /// Trust one more certificate.
    pub fn add(&mut self, fingerprint: CertFingerprint) {
        self.fingerprints.insert(fingerprint);
    }

    /// Whether the peer certificate is one of the trusted ones.
    pub fn admits(&self, certificate: &CertificateDer<'_>) -> bool {
        self.fingerprints
            .contains(&CertFingerprint::of(certificate))
    }

    /// Whether nothing is trusted yet; no connection can pass.
    pub fn is_empty(&self) -> bool {
        self.fingerprints.is_empty()
    }

    pub fn fingerprints(&self) -> impl Iterator<Item = &CertFingerprint> {
        self.fingerprints.iter()
    }
}
