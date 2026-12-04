use serde::Deserialize;
use serde::Serialize;

use crate::id::ClusterId;
use crate::resource::ResourceName;

/// Watch one name.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WatchRequest {
    /// The cluster the caller fixed.
    pub cluster: ClusterId,
    pub name: ResourceName,
}
