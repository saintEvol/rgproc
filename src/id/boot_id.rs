use std::fmt;

use serde::Deserialize;
use serde::Serialize;
use uuid::Uuid;

/// Identity of one start of a business process or of one `exec`.
///
/// A session binds the authenticated principal to this id, and every [`Target`] the
/// process publishes carries it, so a reference to an earlier start is recognized.
///
/// [`Target`]: crate::id::Target
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct BootId(Uuid);

impl BootId {
    /// Mint the id of a new process start.
    pub fn mint() -> Self {
        Self(Uuid::new_v4())
    }

    /// Wrap an id that already exists, for example restored by a test.
    pub const fn from_uuid(uuid: Uuid) -> Self {
        Self(uuid)
    }
}

impl fmt::Display for BootId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0.hyphenated())
    }
}
