use std::collections::BTreeMap;

use serde::Deserialize;
use serde::Serialize;

use crate::id::SessionId;
use crate::resource::NameMode;
use crate::resource::ResourceName;

use crate::server::state_machine::MemberRecord;
use crate::server::state_machine::NameView;

/// One name: its mode, which the first successful claim fixed, and its holders.
///
/// An exclusive name has at most one member; a group has one per session in it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NameRecord {
    pub(super) name: ResourceName,
    pub(super) mode: NameMode,
    pub(super) members: BTreeMap<SessionId, MemberRecord>,
}

impl NameRecord {
    pub(super) fn new(name: ResourceName, mode: NameMode) -> Self {
        Self {
            name,
            mode,
            members: BTreeMap::new(),
        }
    }

    pub(super) fn view(&self) -> NameView {
        NameView::of(self)
    }
}
