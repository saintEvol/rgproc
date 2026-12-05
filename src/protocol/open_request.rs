use serde::Deserialize;
use serde::Serialize;

use crate::holder::HolderKey;
use crate::id::BootId;
use crate::id::ClusterId;

/// Open a session for the authenticated principal and one process start.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OpenRequest {
    /// The cluster the caller fixed. A node of another cluster refuses.
    pub cluster: ClusterId,
    pub boot: BootId,
    /// The public key of the signing key this process start keeps to itself. The session
    /// is bound to it, and every command and renew of the session carries a proof made
    /// with the private key. A start reserves its key before the `Open` is first sent,
    /// so a retry of the same `Open` presents the same key.
    pub holder: HolderKey,
}
