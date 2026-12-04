//! The principals a test can act as.

use std::collections::BTreeMap;

use rgproc::server::node::PrincipalEntry;
#[cfg(feature = "cache")]
use rgproc::tls::PinnedTls;
use rgproc::tls::TlsTrust;

use crate::support::test_identity::TestIdentity;
use crate::support::who::EVERYONE;
use crate::support::who::Who;

/// The identities of every principal of a test cluster.
#[derive(Debug, Clone)]
pub(crate) struct Principals {
    identities: BTreeMap<Who, TestIdentity>,
}

impl Principals {
    /// A fresh self-signed identity for every principal.
    pub(crate) fn mint() -> Self {
        Self {
            identities: EVERYONE
                .into_iter()
                .map(|who| (who, TestIdentity::self_signed()))
                .collect(),
        }
    }

    /// What the node configuration lists to admit them on the client listener.
    pub(crate) fn entries(&self) -> Vec<PrincipalEntry> {
        EVERYONE
            .iter()
            .map(|who| PrincipalEntry {
                fingerprint: self.identities[who].fingerprint,
                principal: rgproc::id::Principal::parse(who.name()).expect("the names are valid"),
                capabilities: who.capabilities().iter().copied().collect(),
            })
            .collect()
    }

    /// The identity a client presents to act as `who`.
    pub(crate) fn tls(&self, who: Who, nodes: &TlsTrust) -> rgproc::tls::PinnedTls {
        self.identities[&who].tls(nodes)
    }

    /// The certificates of every principal: what a process that talks to other
    /// processes over the data channel trusts.
    #[cfg(feature = "cache")]
    pub(crate) fn channel_trust(&self) -> TlsTrust {
        TlsTrust::of(
            self.identities
                .values()
                .map(|identity| identity.fingerprint),
        )
    }

    /// The identity of `who` on the data channel, trusting every other principal.
    #[cfg(feature = "cache")]
    pub(crate) fn channel(&self, who: Who) -> PinnedTls {
        self.identities[&who].tls(&self.channel_trust())
    }

    /// Every principal behind its certificate, as a host of a dataset knows them.
    #[cfg(feature = "cache")]
    pub(crate) fn known(&self) -> Vec<(rgproc::tls::CertFingerprint, rgproc::id::Principal)> {
        EVERYONE
            .iter()
            .map(|who| {
                (
                    self.identities[who].fingerprint,
                    rgproc::id::Principal::parse(who.name()).expect("the names are valid"),
                )
            })
            .collect()
    }

    /// Write the certificate and the key of every principal as PEM files into
    /// `directory`, for a process that reads them from disk.
    pub(crate) fn write_pem(
        &self,
        directory: &std::path::Path,
    ) -> BTreeMap<Who, rgproc::server::node::TlsFiles> {
        EVERYONE
            .iter()
            .map(|who| {
                let identity = &self.identities[who];
                let files = rgproc::server::node::TlsFiles {
                    certificate: directory.join(format!("{}.crt.pem", who.name())),
                    private_key: directory.join(format!("{}.key.pem", who.name())),
                };
                std::fs::write(&files.certificate, &identity.certificate_pem).unwrap();
                std::fs::write(&files.private_key, &identity.key_pem).unwrap();
                (*who, files)
            })
            .collect()
    }
}
