use serde::Deserialize;
use serde::Serialize;

use crate::resource::NameMode;
use crate::resource::ResourceName;

/// One name a session asks to hold, and the mode it asks for.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Claim {
    pub name: ResourceName,
    pub mode: NameMode,
}

impl Claim {
    /// Ask for the only hold on `name`.
    pub fn exclusive(name: &ResourceName) -> Self {
        Self {
            name: name.clone(),
            mode: NameMode::Exclusive,
        }
    }

    /// Ask to publish this session's own member of the group `name`.
    pub fn group_member(name: &ResourceName) -> Self {
        Self {
            name: name.clone(),
            mode: NameMode::Group,
        }
    }
}
