use serde::Deserialize;
use serde::Serialize;

/// Whether a view was confirmed against a quorum.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Authority {
    /// The leader confirmed its leadership with a quorum before the view was read.
    Confirmed,
    /// The node could not confirm a quorum. This is its last observation, which may be
    /// behind the cluster.
    Stale,
}
