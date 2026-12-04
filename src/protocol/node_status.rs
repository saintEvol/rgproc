use serde::Deserialize;
use serde::Serialize;

use crate::id::NodeId;
use crate::id::Revision;

/// What one node reports about itself.
///
/// It comes from the Raft state of that node alone, without contacting another node.
/// A leader that lost its quorum keeps reporting `is_leader` until it learns otherwise.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeStatus {
    pub node_id: NodeId,
    /// The leader this node knows of.
    pub leader: Option<NodeId>,
    pub is_leader: bool,
    /// The log position this node applied to.
    pub applied: Option<Revision>,
    /// Whether the Raft node of this voter still runs.
    pub running: bool,
    /// The voters of the cluster, as the membership in effect on this node names them.
    ///
    /// That is the membership the node received, which may be ahead of what it
    /// applied: a node that received a membership entry reports its voters before it
    /// applied it, and `applied` says how far it got.
    pub voters: Vec<NodeId>,
}
