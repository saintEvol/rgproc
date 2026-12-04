//! The one change to make next for the voters of the cluster to be a given set.

use crate::id::NodeId;

/// One step towards a set of voters: each is one entry of the log that takes effect
/// at once.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum VoterStep {
    /// Make the learner a voter. It has to be a member that replicated everything
    /// the cluster committed.
    Add(NodeId),

    /// Take the voter out of the cluster altogether.
    Remove(NodeId),

    /// Change nothing, but write an entry the voters have to acknowledge: it tells
    /// those that are still there from those that are gone, before a voter that is
    /// still there is taken out.
    Probe,
}
