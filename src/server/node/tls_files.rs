use std::path::PathBuf;

use serde::Deserialize;
use serde::Serialize;

/// Where the TLS material of a node or a client is kept, as PEM files.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TlsFiles {
    /// The certificate this node presents.
    pub certificate: PathBuf,
    /// The private key of that certificate.
    pub private_key: PathBuf,
}
