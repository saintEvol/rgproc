use std::fmt;

use crate::resource::ResourceName;

/// The registration does not hold the name.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NotHeld {
    pub name: ResourceName,
}

impl fmt::Display for NotHeld {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "the registration does not hold {}", self.name)
    }
}

impl std::error::Error for NotHeld {}

impl From<NotHeld> for crate::client::ClientError {
    fn from(not_held: NotHeld) -> Self {
        Self::NotHeld {
            name: not_held.name,
        }
    }
}
