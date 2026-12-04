use std::fmt;

use serde::Deserialize;
use serde::Serialize;

use crate::resource::NameMode;
use crate::resource::ResourceName;

/// A lookup asked for a name that exists with another mode.
///
/// This is the third result of a lookup, apart from a successful (possibly empty) answer
/// and an unavailable cluster.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModeMismatch {
    pub name: ResourceName,
    pub expected: NameMode,
    pub actual: NameMode,
}

impl ModeMismatch {
    pub(super) fn exclusive(name: &ResourceName, actual: NameMode) -> Self {
        Self {
            name: name.clone(),
            expected: NameMode::Exclusive,
            actual,
        }
    }

    pub(super) fn group(name: &ResourceName, actual: NameMode) -> Self {
        Self {
            name: name.clone(),
            expected: NameMode::Group,
            actual,
        }
    }
}

impl fmt::Display for ModeMismatch {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{} is a {:?} name, not a {:?} name",
            self.name, self.actual, self.expected
        )
    }
}

impl std::error::Error for ModeMismatch {}
