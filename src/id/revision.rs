use std::fmt;

use serde::Deserialize;
use serde::Serialize;

/// The log position a directory view has been applied to.
///
/// Ordinary renews advance the position while a resource keeps the fence of its
/// original grant. A revision is meaningful only together with its cluster.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Revision(u64);

impl Revision {
    /// The position before any entry was applied.
    pub const BEFORE_ANY: Self = Self(0);

    pub const fn new(log_position: u64) -> Self {
        Self(log_position)
    }

    pub const fn get(self) -> u64 {
        self.0
    }
}

impl fmt::Display for Revision {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}
