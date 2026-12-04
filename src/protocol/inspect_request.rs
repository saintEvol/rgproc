use serde::Deserialize;
use serde::Serialize;

use crate::id::ClusterId;
use crate::resource::ResourceName;

/// Ask for names with every holder and phase.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InspectRequest {
    /// The cluster the caller fixed.
    pub cluster: ClusterId,
    /// Restrict the view to one name. `None` returns every name.
    pub name: Option<ResourceName>,
}
