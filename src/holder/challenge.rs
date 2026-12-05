use std::fmt;

use serde::Deserialize;
use serde::Serialize;
use uuid::Uuid;

/// The value a resource mints for one activation alone.
///
/// A proof answers the one challenge it names. A resource gives each challenge out once
/// and keeps it only until the proof it waits for is checked, so a proof sent again
/// answers a challenge that is no longer outstanding.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Challenge(Uuid);

impl Challenge {
    /// Mint the value of a new challenge.
    pub fn mint() -> Self {
        Self(Uuid::new_v4())
    }
}

impl fmt::Display for Challenge {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0.hyphenated())
    }
}
