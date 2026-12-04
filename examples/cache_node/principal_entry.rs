use rgproc::id::Principal;
use rgproc::tls::CertFingerprint;

/// A principal behind a certificate, as this process knows the others.
#[derive(Debug, Clone, PartialEq, Eq, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PrincipalEntry {
    pub fingerprint: CertFingerprint,
    pub principal: Principal,
}
