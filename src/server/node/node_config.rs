//! The configuration of one directory node.

use std::path::Path;
use std::path::PathBuf;

use serde::Deserialize;
use serde::Serialize;

use crate::server::node::PrincipalEntry;
use crate::server::node::node_config_error::NodeConfigError;

use crate::id::ClusterId;
use crate::id::NodeId;
use crate::server::node::raft_timings::RaftTimings;
use crate::server::node::tls_files::TlsFiles;
use crate::server::storage::FaultArm;
use crate::tls::CertFingerprint;

/// One voter of the directory: what it persists, where it listens and whom it trusts.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NodeConfig {
    /// The persistent identity of this voter.
    pub node_id: NodeId,
    /// The cluster this voter serves. A persisted state of another cluster is refused.
    pub cluster_id: ClusterId,
    /// The volume of this voter. No other voter uses it.
    pub data_dir: PathBuf,
    /// The inner-network listener for Raft RPC, as `host:port`.
    pub raft_listen: String,
    /// The listener for clients and management, as `host:port`.
    pub client_listen: String,
    #[serde(default)]
    pub raft: RaftTimings,
    pub tls: TlsFiles,
    /// The certificates of the voters this node accepts Raft RPC from.
    #[serde(default)]
    pub trusted_voters: Vec<CertFingerprint>,
    /// Who may use the client listener, and what each may do.
    #[serde(default)]
    pub principals: Vec<PrincipalEntry>,
    /// Failures to inject, for the acceptance tests. Empty for a real deployment.
    #[serde(default)]
    pub faults: Vec<FaultArm>,
}

impl NodeConfig {
    /// Read a node configuration from a TOML file.
    ///
    /// Relative paths are relative to the directory of the file.
    pub fn load(path: impl AsRef<Path>) -> Result<Self, NodeConfigError> {
        let path = path.as_ref();
        let text = std::fs::read_to_string(path)?;
        let config: NodeConfig = toml::from_str(&text).map_err(NodeConfigError::Toml)?;
        let base = path.parent().unwrap_or(Path::new("."));
        let resolve = |file: PathBuf| {
            if file.is_absolute() {
                file
            } else {
                base.join(file)
            }
        };
        Ok(NodeConfig {
            data_dir: resolve(config.data_dir),
            tls: TlsFiles {
                certificate: resolve(config.tls.certificate),
                private_key: resolve(config.tls.private_key),
            },
            ..config
        })
    }
}
