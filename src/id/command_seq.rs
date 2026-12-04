use std::fmt;

use serde::Deserialize;
use serde::Serialize;

/// The position of a sequenced session command among the session's commands.
///
/// A command's identity is `(SessionId, seq)`. The session keeps at most one command
/// unconfirmed, so it numbers them 1, 2, 3, ... and resends an unconfirmed one with the
/// same number.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct CommandSeq(u64);

impl CommandSeq {
    /// The first sequence number of a session, used by its `AcquireAll`.
    pub const FIRST: Self = Self(1);

    /// The position before the first command, as if the session had applied none.
    pub const BEFORE_FIRST: Self = Self(0);

    pub const fn new(value: u64) -> Self {
        Self(value)
    }

    pub const fn get(self) -> u64 {
        self.0
    }

    /// The sequence number that follows this one.
    pub fn next(self) -> Self {
        Self(self.0 + 1)
    }
}

impl fmt::Display for CommandSeq {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}
