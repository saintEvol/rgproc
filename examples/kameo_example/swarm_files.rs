use std::path::PathBuf;

use serde::Deserialize;
use serde::Serialize;

/// The PEM files of the Kameo swarm of this process.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SwarmFiles {
    /// The file holding the private key of this peer.
    pub key: PathBuf,
    /// The multiaddr this node listens on.
    pub listen: String,
    /// The peers this node connects to and accepts, as base58 peer ids.
    pub trusted: Vec<String>,
}
