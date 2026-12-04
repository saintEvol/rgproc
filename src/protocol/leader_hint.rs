use serde::Deserialize;
use serde::Serialize;

use crate::id::NodeId;

/// Where to send the request next: the leader a node knows of.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LeaderHint {
    pub node_id: NodeId,
    /// The client listener of the leader, as `host:port`.
    pub client_addr: String,
}
