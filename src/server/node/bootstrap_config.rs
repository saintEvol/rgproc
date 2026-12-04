//! The configuration of the one management call that forms a cluster.

use std::path::Path;
use std::path::PathBuf;

use serde::Deserialize;
use serde::Serialize;

use crate::server::node::bootstrap_config_error::BootstrapConfigError;

use crate::id::ClusterId;
use crate::protocol::VoterEndpoint;
use crate::server::node::tls_files::TlsFiles;

/// What the management client hands to one empty node to form a cluster.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BootstrapConfig {
    /// The identity minted for this cluster.
    pub cluster_id: ClusterId,
    /// How long the leader observes a session after each applied renew.
    pub observe_window_ms: u64,
    /// The client listener of one node that is already serving, as `host:port`.
    pub target: String,
    /// The initial voters.
    pub voters: Vec<VoterEndpoint>,
    /// The certificate the management client presents.
    pub tls: TlsFiles,
    /// A PEM file with the certificates of the voters the client trusts.
    ///
    /// It has to hold the certificate of `target`, and that of every node a request may
    /// go on to: a node that is not the leader names the leader, and the request is sent
    /// there. A deployment that gives each voter a certificate of its own puts all of
    /// them in this one file.
    pub trusted_certificate: PathBuf,
}

impl BootstrapConfig {
    /// Read a bootstrap configuration from a TOML file.
    ///
    /// Relative paths are relative to the directory of the file.
    pub fn load(path: impl AsRef<Path>) -> Result<Self, BootstrapConfigError> {
        let path = path.as_ref();
        let text = std::fs::read_to_string(path)?;
        let config: BootstrapConfig = toml::from_str(&text).map_err(BootstrapConfigError::Toml)?;
        let base = path.parent().unwrap_or(Path::new("."));
        let resolve = |file: PathBuf| {
            if file.is_absolute() {
                file
            } else {
                base.join(file)
            }
        };
        Ok(BootstrapConfig {
            tls: TlsFiles {
                certificate: resolve(config.tls.certificate),
                private_key: resolve(config.tls.private_key),
            },
            trusted_certificate: resolve(config.trusted_certificate),
            ..config
        })
    }
}
