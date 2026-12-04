use serde::Deserialize;
use serde::Serialize;

use crate::id::BootId;
use crate::id::ClusterId;

/// Open a session for the authenticated principal and one process start.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OpenRequest {
    /// The cluster the caller fixed. A node of another cluster refuses.
    pub cluster: ClusterId,
    pub boot: BootId,
}
