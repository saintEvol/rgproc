use crate::id::ClusterId;
use crate::id::Revision;
use crate::protocol::Refusal;
use crate::protocol::UnavailableReason;

/// How one logical request ended.
#[derive(Debug)]
pub(crate) enum ExchangeOutcome<T> {
    /// A node answered for the cluster.
    Answered {
        revision: Option<Revision>,
        value: T,
    },

    /// A node refused the request before anything entered the log.
    Refused { reason: Refusal },

    /// No node answered for the cluster. A node may have said it cannot answer now,
    /// or refused a command a node may have taken before; every seed may not have
    /// been reached in a row, or, a node of the cluster having been reached before,
    /// every seed in a row may have led to a node of another cluster, and the exchange
    /// gave up; or the time ran out, or what was left of it was not enough for
    /// another attempt with its whole time. `submitted` tells whether a node may have
    /// taken the request.
    Unresolved {
        submitted: bool,
        reason: UnavailableReason,
    },

    /// A node answered for another cluster than the caller fixed.
    ClusterMismatch { served: ClusterId },
}
