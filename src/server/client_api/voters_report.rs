//! When the leader may decide the next step of a change of the voters on what it
//! read of them.

use crate::server::raft_types::LogId;

/// Whether the leader may decide the next step of a change of the voters on what it
/// read: the report of the voters saw the same membership commit as the state holds
/// committed, and no membership entry is in flight.
///
/// Raft writes the report, its metrics, one turn of its core after it answered that an
/// entry committed. On a runtime of several threads the next step may be decided in
/// between, on the report of before the probe, which says of no voter whether it
/// acknowledged that entry. The report is from before the commit only until the core
/// wrote a newer one, and that names the committed membership as the state does.
pub(super) fn settled(reported: Option<LogId>, committed: Option<LogId>, in_flight: bool) -> bool {
    !in_flight && reported == committed
}

#[cfg(test)]
mod tests {
    use openraft::RaftTypeConfig;
    use openraft::vote::RaftLeaderIdExt;

    use super::settled;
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

    #[test]
    fn the_next_step_is_decided_only_on_a_report_that_saw_the_committed_membership() {
        // Nothing committed, nothing in flight.
        assert!(settled(None, None, false));
        // The report saw the entry the state holds committed.
        assert!(settled(Some(log(7)), Some(log(7)), false));

        // The report is from before the entry committed: it says of no voter whether
        // it acknowledged the entry, and whoever it counts as there was counted for
        // an earlier one.
        assert!(!settled(Some(log(6)), Some(log(7)), false));
        assert!(!settled(None, Some(log(7)), false));

        // An entry is in flight, whatever the report saw.
        assert!(!settled(Some(log(7)), Some(log(7)), true));
        assert!(!settled(None, None, true));
    }
}
