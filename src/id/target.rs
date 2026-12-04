use serde::Deserialize;
use serde::Serialize;

use crate::id::BootId;
use crate::id::EndpointId;

/// The instance that receives a call: the process start and the actor activation.
///
/// A process restart replaces both parts, a supervised restart of one actor replaces
/// only the endpoint while the process keeps its resource grant.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct Target {
    pub boot: BootId,
    pub endpoint: EndpointId,
}

impl Target {
    pub const fn new(boot: BootId, endpoint: EndpointId) -> Self {
        Self { boot, endpoint }
    }
}

impl std::fmt::Display for Target {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Both parts are fixed-width UUIDs, so the slash tells them apart.
        write!(f, "{}/{}", self.boot, self.endpoint)
    }
}
