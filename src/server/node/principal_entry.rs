//! Who may use the client listener, and what each one may do.

use std::collections::BTreeSet;

use serde::Deserialize;
use serde::Serialize;

use crate::protocol::Capability;
use crate::tls::CertFingerprint;

/// What a principal that opened a session is allowed to do on the client listener.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PrincipalEntry {
    /// The SHA-256 digest of the DER certificate of this principal, as 64 hex digits.
    pub fingerprint: CertFingerprint,
    /// The name sessions of this principal are bound to.
    pub principal: crate::id::Principal,
    #[serde(default)]
    pub capabilities: BTreeSet<Capability>,
}
