//! Which voters the leader heard of lately: each of them acknowledged everything the
//! cluster committed.

use std::collections::BTreeMap;
use std::collections::BTreeSet;

use crate::id::NodeId;
use crate::server::raft_types::LogId;

/// The voters that replicated everything the cluster committed, as the leader keeps
/// what each of them acknowledged.
///
/// A voter that did not is gone, or behind. For telling one from the other, or for
/// telling a voter that just died from one that is merely idle, this is no proof: a
/// voter that acknowledged the last entry and died a moment after is still counted.
/// It is exact right after an entry committed, which is why a change of the voters
/// that takes one out while others are gone begins with an entry that changes
/// nothing: see [`VoterStep::Probe`](crate::server::client_api::voter_step::VoterStep::Probe).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(super) struct CaughtUp(BTreeSet<NodeId>);

impl CaughtUp {
    /// From what the leader reports of each voter: what the cluster committed, and
    /// what each of them acknowledged last. The leader itself is always among them.
    pub(super) fn of(
        committed: Option<LogId>,
        replication: Option<&BTreeMap<NodeId, Option<LogId>>>,
        leader: NodeId,
    ) -> Self {
        let committed = committed.map(|log| log.index);
        let caught_up = replication
            .into_iter()
            .flatten()
            .filter(|(_, matched)| match (matched, committed) {
                (Some(matched), Some(committed)) => matched.index >= committed,
                // Something is committed, and this voter acknowledged none of it, or
                // was never asked: it is behind, or gone.
                (None, Some(_)) => false,
                // Nothing is committed: whoever acknowledged anything stands.
                _ => true,
            })
            .map(|(voter, _)| *voter)
            .chain([leader])
            .collect();
        Self(caught_up)
    }

    /// The voters named, for a test of what is made of them.
    #[cfg(test)]
    pub(super) fn from_ids(voters: impl IntoIterator<Item = NodeId>) -> Self {
        Self(voters.into_iter().collect())
    }

    pub(super) fn contains(&self, voter: &NodeId) -> bool {
        self.0.contains(voter)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use openraft::RaftTypeConfig;
    use openraft::vote::RaftLeaderIdExt;

    use super::CaughtUp;
    use crate::id::NodeId;
    use crate::server::raft_types::LogId;
    use crate::server::raft_types::TypeConfig;

    fn voter(id: u64) -> NodeId {
        NodeId::new(id)
    }

    /// The entry `index` of the first leader of the first term.
    fn log(index: u64) -> LogId {
        let leader = <TypeConfig as RaftTypeConfig>::LeaderId::new_committed(1, voter(1));
        LogId::new(leader, index)
    }

    fn acked(index: u64) -> Option<LogId> {
        Some(log(index))
    }

    fn caught_up(
        committed: Option<u64>,
        replication: Option<&BTreeMap<NodeId, Option<LogId>>>,
        leader: NodeId,
    ) -> CaughtUp {
        CaughtUp::of(committed.map(log), replication, leader)
    }

    #[test]
    fn a_voter_is_there_once_it_acknowledged_everything_the_cluster_committed() {
        // Nothing is reported, which a leader never does: the arm is kept for the
        // case, and the leader alone is there.
        assert_eq!(
            caught_up(Some(10), None, voter(1)),
            CaughtUp::from_ids([voter(1)])
        );

        // 2 acknowledged the entry committed, 3 one before it, 4 acknowledged nothing,
        // 5 is the leader, which reports nothing of itself.
        let replication = BTreeMap::from([
            (voter(2), acked(10)),
            (voter(3), acked(9)),
            (voter(4), None),
        ]);
        assert_eq!(
            caught_up(Some(10), Some(&replication), voter(5)),
            CaughtUp::from_ids([voter(2), voter(5)])
        );

        // More than what is committed counts as caught up, and the leader may be one
        // of those reported.
        let replication = BTreeMap::from([
            (voter(2), acked(11)),
            (voter(3), acked(10)),
            (voter(5), acked(10)),
        ]);
        assert_eq!(
            caught_up(Some(10), Some(&replication), voter(5)),
            CaughtUp::from_ids([voter(2), voter(3), voter(5)])
        );

        // Nothing is committed: whoever acknowledged anything stands, and whoever was
        // never asked too.
        let replication = BTreeMap::from([(voter(2), acked(0)), (voter(3), None)]);
        assert_eq!(
            caught_up(None, Some(&replication), voter(5)),
            CaughtUp::from_ids([voter(2), voter(3), voter(5)])
        );
    }
}
