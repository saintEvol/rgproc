//! A self-signed identity for a test, as a deployment would list it.

use rcgen::CertifiedKey;
use rgproc::tls::CertFingerprint;
use rgproc::tls::PinnedTls;
use rgproc::tls::TlsIdentity;
use rgproc::tls::TlsTrust;

/// The certificate and the key of one test participant.
#[derive(Debug, Clone)]
pub(crate) struct TestIdentity {
    pub(crate) certificate_pem: String,
    pub(crate) key_pem: String,
    pub(crate) fingerprint: CertFingerprint,
}

impl TestIdentity {
    pub(crate) fn self_signed() -> Self {
        let CertifiedKey { cert, signing_key } =
            rcgen::generate_simple_self_signed(vec!["127.0.0.1".to_string()])
                .expect("rcgen signs a certificate");
        Self {
            certificate_pem: cert.pem(),
            key_pem: signing_key.serialize_pem(),
            fingerprint: CertFingerprint::of(cert.der()),
        }
    }

    /// The identity as a client presents it, trusting `trust`.
    pub(crate) fn tls(&self, trust: &TlsTrust) -> PinnedTls {
        let identity = TlsIdentity::from_pem(&self.certificate_pem, &self.key_pem)
            .expect("the identity was just written");
        PinnedTls::new(identity, trust.clone())
    }
}

/// Trust exactly these identities.
pub(crate) fn trust(identities: &[&TestIdentity]) -> TlsTrust {
    TlsTrust::of(identities.iter().map(|identity| identity.fingerprint))
}
