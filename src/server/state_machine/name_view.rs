use serde::Deserialize;
use serde::Serialize;

use crate::resource::NameMode;
use crate::resource::ResourceName;

use crate::server::state_machine::MemberView;
use crate::server::state_machine::NameRecord;

/// One name with all of its holders and their phases.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NameView {
    pub name: ResourceName,
    pub mode: NameMode,
    pub members: Vec<MemberView>,
}

impl NameView {
    pub(super) fn of(record: &NameRecord) -> Self {
        Self {
            name: record.name.clone(),
            mode: record.mode,
            members: record.members.values().map(MemberView::of).collect(),
        }
    }
}
