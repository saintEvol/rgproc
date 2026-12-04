//! Who may use the client listener, by certificate.

use std::collections::BTreeMap;

use crate::server::node::NodeError;
use crate::tls::CertFingerprint;
use crate::tls::TlsTrust;

use super::principal_entry::PrincipalEntry;

/// Every principal the client listener knows, by certificate fingerprint.
#[derive(Debug, Clone, Default)]
pub(crate) struct PrincipalTable {
    entries: BTreeMap<CertFingerprint, PrincipalEntry>,
}

impl PrincipalTable {
    /// The table of these `entries`.
    ///
    /// One certificate is one principal. Two entries for one certificate are a
    /// configuration mistake: nothing could tell which of the two a connection is, and
    /// keeping one silently would be a guess.
    pub(crate) fn new(
        entries: impl IntoIterator<Item = PrincipalEntry>,
    ) -> Result<Self, NodeError> {
        let mut table = Self {
            entries: BTreeMap::new(),
        };
        for entry in entries {
            if table
                .entries
                .insert(entry.fingerprint, entry.clone())
                .is_some()
            {
                return Err(NodeError::PrincipalTwice {
                    fingerprint: entry.fingerprint,
                });
            }
        }
        Ok(table)
    }

    /// The certificates the client listener admits.
    pub(crate) fn trust(&self) -> TlsTrust {
        TlsTrust::of(self.entries.keys().copied())
    }

    /// The principal behind a certificate the handshake accepted.
    pub(crate) fn resolve(
        &self,
        certificate: &rustls_pki_types::CertificateDer<'_>,
    ) -> Option<&PrincipalEntry> {
        self.entries.get(&CertFingerprint::of(certificate))
    }
}
