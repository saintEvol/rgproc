use serde::Deserialize;
use serde::Serialize;

use crate::resource::NameMode;
use crate::resource::ResourceName;

use crate::server::state_machine::MemberView;

/// One name with all of its holders and their phases.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NameView {
    pub name: ResourceName,
    pub mode: NameMode,
    pub members: Vec<MemberView>,
}
