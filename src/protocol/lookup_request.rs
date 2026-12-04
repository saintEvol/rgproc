use serde::Deserialize;
use serde::Serialize;

use crate::id::ClusterId;
use crate::resource::ResourceName;

/// Ask for the holder or the members of one name.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LookupRequest {
    /// The cluster the caller fixed.
    pub cluster: ClusterId,
    pub name: ResourceName,
}
