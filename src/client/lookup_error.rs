use std::fmt;

use crate::id::ClusterId;
use crate::protocol::UnavailableReason;
use crate::server::state_machine::ModeMismatch;

/// Why a lookup failed. A lookup has three results apart from success: the name has
/// another mode, no authoritative answer exists, or a node serves another cluster.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LookupError {
    /// The name exists with another mode than the lookup asked for.
    WrongMode(ModeMismatch),

    /// No authoritative answer exists.
    Unavailable(UnavailableReason),

    /// A node serves another cluster than the client fixed.
    ClusterMismatch {
        expected: ClusterId,
        served: ClusterId,
    },

    /// A node answered in a way the client cannot act on.
    Protocol(String),
}

impl fmt::Display for LookupError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::WrongMode(mismatch) => write!(f, "{mismatch}"),
            Self::Unavailable(reason) => write!(f, "no authoritative answer: {reason:?}"),
            Self::ClusterMismatch { expected, served } => write!(
                f,
                "a node serves cluster {served}, not the expected cluster {expected}"
            ),
            Self::Protocol(reason) => write!(f, "a node answered unexpectedly: {reason}"),
        }
    }
}

impl std::error::Error for LookupError {}
