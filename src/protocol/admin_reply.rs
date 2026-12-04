use serde::Deserialize;
use serde::Serialize;

use crate::id::NodeId;
use crate::server::state_machine::LeasePolicy;

/// The answer to a management request.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AdminReply {
    /// The cluster has its identity and a leader that a quorum follows; the directory is
    /// readable there. The voters are the ones the cluster has.
    Bootstrapped { voters: Vec<NodeId> },

    /// The voter is a learner that caught up with the leader.
    LearnerAdded { voter: NodeId },

    /// The voter is a learner, but it did not catch up with the leader within the time
    /// the node gives it. Asking again says whether it caught up since.
    LearnerBehind { voter: NodeId },

    /// The voters are now exactly these.
    VotersChanged { voters: Vec<NodeId> },

    /// The cluster already exists with other voters than the ones given. These are its
    /// voters.
    BootstrapConflict { voters: Vec<NodeId> },

    /// The cluster is already configured with another lease window, this one.
    AnotherLeasePolicy { lease: LeasePolicy },

    /// A voter that should become a member is no member of the cluster: it was never
    /// added as a learner, or it left altogether when it was taken out. Nothing of the
    /// change was made.
    NotALearner { voter: NodeId },

    /// The change of the membership was refused, and nothing more was made: what the
    /// earlier steps of the same call committed stands. By Raft, for a fault of the
    /// change itself; or by the node, because no voter was given, or because the
    /// cluster took no change in the time the node gives the request, as while
    /// another change is still committing or the leader committed nothing of its own
    /// yet. Forming a cluster is refused the same way: a voter given twice or not at
    /// all, an address a voter's address may not have (see
    /// [`VoterEndpoint::check`](crate::protocol::VoterEndpoint::check)), or a membership
    /// Raft refuses to begin with. Adding a learner with such an address is refused the
    /// same way too.
    MembershipRefused { reason: String },
}
