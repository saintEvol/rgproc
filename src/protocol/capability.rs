use serde::Deserialize;
use serde::Serialize;

/// What an authenticated principal is allowed to do.
///
/// The directory binds the identity of a session to its authenticated principal. Holding
/// exclusive names, registering into groups and managing voters are each granted
/// separately.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Capability {
    /// Claim exclusive names.
    Exclusive,
    /// Publish a member of a group.
    Group,
    /// Bootstrap the cluster and change the voters.
    Admin,
}
