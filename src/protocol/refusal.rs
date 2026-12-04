use serde::Deserialize;
use serde::Serialize;

use crate::protocol::Capability;
use crate::server::state_machine::ModeMismatch;

/// A determinate refusal by a node, decided before anything enters the log.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Refusal {
    /// The principal is not allowed to do this.
    Forbidden { capability: Capability },
    /// The request names another cluster than the node serves.
    ClusterMismatch { served: crate::id::ClusterId },
    /// A lookup asked for a name that exists with another mode.
    ModeMismatch(ModeMismatch),
    /// The body of the request could not be understood, or is larger than a node reads.
    Malformed,
}
