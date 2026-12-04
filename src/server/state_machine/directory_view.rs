use serde::Deserialize;
use serde::Serialize;

use crate::id::ClusterId;
use crate::id::Revision;

use crate::server::state_machine::LeasePolicy;
use crate::server::state_machine::NameView;

/// Every name with every holder and its phase, read at one log position.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DirectoryView {
    pub cluster: Option<ClusterId>,
    /// The log position this view was applied to.
    pub revision: Option<Revision>,
    pub lease: Option<LeasePolicy>,
    pub names: Vec<NameView>,
}
