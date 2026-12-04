use std::fmt;

use crate::client::ClientError;
use crate::id::Target;
use crate::resource::GrantFence;

/// Why the handler of an exported actor refused a business call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AdmissionError {
    /// The local admission gate is closed: the session lost its ownership, or the
    /// registration closed.
    Gate(ClientError),
    /// The call names another activation than the one handling it.
    StaleTarget {
        /// The activation the call names.
        requested: Target,
        /// The activation that received it.
        published: Target,
    },
    /// The call carries a grant other than the one the resource was activated with.
    FenceMismatch {
        /// The grant the call carries.
        presented: GrantFence,
        /// The grant this activation holds.
        grant: GrantFence,
    },
}

impl fmt::Display for AdmissionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Gate(error) => write!(f, "the local admission gate refused: {error}"),
            Self::StaleTarget {
                requested,
                published,
            } => write!(
                f,
                "the call names activation {requested}, which is not this one ({published})"
            ),
            Self::FenceMismatch { presented, grant } => write!(
                f,
                "the call carries the grant at position {}, this activation holds {}",
                presented.index, grant.index
            ),
        }
    }
}

impl std::error::Error for AdmissionError {}
