use std::fmt;

use crate::id::ClusterId;
use crate::protocol::AdminReply;
use crate::protocol::Refusal;
use crate::protocol::UnavailableReason;

/// Why a management request failed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AdminError {
    /// The node or Raft refused the management operation.
    Refused(AdminReply),

    /// A node refused the request before anything entered the log.
    NotAllowed(Refusal),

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

impl fmt::Display for AdminError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Refused(reply) => write!(f, "the management operation was refused: {reply:?}"),
            Self::NotAllowed(refusal) => write!(f, "a node refused the request: {refusal:?}"),
            Self::Unavailable(reason) => write!(f, "no authoritative answer: {reason:?}"),
            Self::ClusterMismatch { expected, served } => write!(
                f,
                "a node serves cluster {served}, not the expected cluster {expected}"
            ),
            Self::Protocol(reason) => write!(f, "a node answered unexpectedly: {reason}"),
        }
    }
}

impl std::error::Error for AdminError {}
