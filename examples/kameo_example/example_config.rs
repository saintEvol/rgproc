use std::path::Path;
use std::path::PathBuf;

use serde::Deserialize;
use serde::Serialize;

use rgproc::id::ClusterId;
use rgproc::id::Principal;
use rgproc::resource::ResourceName;
use rgproc::server::node::TlsFiles;

use super::swarm_files::SwarmFiles;

/// The configuration of one example process, as a TOML file.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExampleConfig {
    pub cluster_id: ClusterId,
    /// The exclusive name the service holds.
    pub resource: ResourceName,
    /// The client listeners of the directory voters.
    pub seeds: Vec<String>,
    /// The principal configured for the caller's signing peer.
    pub caller: Principal,
    /// The peer ID with authority to call the service and its manager.
    pub caller_peer: String,
    /// The PEM certificates of the directory voters this process trusts.
    pub trusted: PathBuf,
    pub tls: TlsFiles,
    pub swarm: SwarmFiles,
}

impl ExampleConfig {
    /// Read the configuration from a TOML file. Relative paths are relative to the
    /// directory of the file.
    pub fn load(path: impl AsRef<Path>) -> Result<Self, String> {
        let path = path.as_ref();
        let text = std::fs::read_to_string(path)
            .map_err(|error| format!("{} cannot be read: {error}", path.display()))?;
        let config: ExampleConfig = toml::from_str(&text)
            .map_err(|error| format!("the configuration is not valid: {error}"))?;
        let base = path.parent().unwrap_or(Path::new("."));
        let resolve = |file: PathBuf| {
            if file.is_absolute() {
                file
            } else {
                base.join(file)
            }
        };
        Ok(ExampleConfig {
            trusted: resolve(config.trusted),
            tls: TlsFiles {
                certificate: resolve(config.tls.certificate),
                private_key: resolve(config.tls.private_key),
            },
            swarm: SwarmFiles {
                key: resolve(config.swarm.key),
                ..config.swarm
            },
            ..config
        })
    }
}
