use serde::Deserialize;
use serde::Serialize;

use crate::resource::GrantFence;
use crate::resource::ResourceName;

/// A name together with the grant it is held under.
///
/// Commands that change a held name carry this, so the directory can refuse a command
/// written against a grant that was already released and given to another session.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Hold {
    pub name: ResourceName,
    pub fence: GrantFence,
}

impl Hold {
    pub const fn new(name: ResourceName, fence: GrantFence) -> Self {
        Self { name, fence }
    }
}
