use std::fmt;

use super::dial_error::DialError;

/// Why a connection to a peer could not be ensured.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EnsurePeerError {
    /// The swarm is not running in this process.
    SwarmNotRunning,
    /// The peer could not be reached.
    Unreachable(DialError),
}

impl fmt::Display for EnsurePeerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::SwarmNotRunning => write!(f, "the Kameo swarm is not running"),
            Self::Unreachable(error) => write!(f, "{error}"),
        }
    }
}

impl std::error::Error for EnsurePeerError {}

impl From<DialError> for EnsurePeerError {
    fn from(error: DialError) -> Self {
        Self::Unreachable(error)
    }
}
