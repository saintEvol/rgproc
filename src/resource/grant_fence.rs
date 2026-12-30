use serde::Deserialize;
use serde::Serialize;

use crate::id::ClusterId;
use crate::resource::ResourceName;

/// The credential of one grant: the cluster, the name and the log position of the
/// successful `AcquireAll` or `ClaimOne`.
///
/// Several names acquired by one command share the position. A leader change keeps the
/// fence; a release followed by a new grant always yields a larger position, because
/// log positions never repeat. The writing side of a resource activates the fence and
/// rejects writes that carry an older one.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GrantFence {
    pub cluster: ClusterId,
    pub name: ResourceName,
    pub index: u64,
}

impl GrantFence {
    pub const fn new(cluster: ClusterId, name: ResourceName, index: u64) -> Self {
        Self {
            cluster,
            name,
            index,
        }
    }

    pub const fn index(&self) -> u64 {
        self.index
    }
}
