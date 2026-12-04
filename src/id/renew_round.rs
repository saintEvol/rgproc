use std::fmt;

use serde::Deserialize;
use serde::Serialize;

/// The client's count of a renew within its session.
///
/// Renews are not sequenced commands: one that goes missing must not break the command
/// numbering. The round still identifies a resend, so a duplicate renew is answered
/// as a renew and extends nothing. The count is the driver's, from the `Open` of the
/// session it holds: a repeated `Open` starts the rounds again.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct RenewRound(u64);

impl RenewRound {
    /// The first round of a session.
    pub const FIRST: Self = Self(1);

    /// No round applied yet.
    pub const BEFORE_FIRST: Self = Self(0);

    pub const fn new(value: u64) -> Self {
        Self(value)
    }

    pub const fn get(self) -> u64 {
        self.0
    }

    /// The round that follows this one.
    pub const fn next(self) -> Self {
        Self(self.0 + 1)
    }
}

impl fmt::Display for RenewRound {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}
