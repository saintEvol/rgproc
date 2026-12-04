//! What the cluster is made of at one moment, and the one step to make next for its
//! voters to be a given set.

use std::collections::BTreeSet;

use crate::id::NodeId;
use crate::server::client_api::caught_up::CaughtUp;
use crate::server::client_api::step_refused::StepRefused;
use crate::server::client_api::voter_step::VoterStep;

/// The nodes the committed membership of this node names: its voters, and every node
/// it knows, voters and learners.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct Members {
    pub(super) voters: BTreeSet<NodeId>,
    pub(super) known: BTreeSet<NodeId>,
}

impl Members {
    /// The one step to make next for the voters to be `wanted`, on the node `leader`
    /// that leads. `Err` is why there is no step: a reply to give instead, or a
    /// learner that is to come and did not replicate what the cluster committed.
    ///
    /// A change is made one voter at a time, each as one entry of the log that takes
    /// effect at once. A change of several voters at once would go through a joint
    /// configuration, which needs a quorum of both the old and the new set, and stays
    /// in place if the call that drives it is given up halfway. One voter at a time,
    /// the cluster is always in an ordinary configuration, and a call that is
    /// interrupted is simply made again: it goes on from where the cluster is.
    ///
    /// Which voters are there is learned first, with an entry that changes nothing:
    /// `caught_up` has to come from after an entry committed in this call, `fresh`,
    /// and until then the step is that probe. A voter that acknowledged the last entry
    /// a moment ago and is gone since is otherwise taken for there.
    ///
    /// Voters that come are made voters first: a bigger cluster commits as easily as
    /// the smaller one did. Each has to be a member, and to have replicated everything
    /// the cluster committed. A voter that is gone, made a voter, counts in every
    /// quorum from then on: with voters to go after it, the cluster may be left
    /// needing the one that is not there.
    ///
    /// Then voters go, one at a time, and the order keeps the cluster able to commit:
    /// a voter that is gone goes first, since taking it out never costs a vote that
    /// could be had. The node that leads goes last of all: until then it is there to
    /// make the other changes.
    pub(super) fn next_step(
        &self,
        wanted: &BTreeSet<NodeId>,
        leader: NodeId,
        caught_up: &CaughtUp,
        fresh: bool,
    ) -> Result<Option<VoterStep>, StepRefused> {
        if let Some(stranger) = wanted
            .iter()
            .find(|voter| !self.voters.contains(voter) && !self.known.contains(voter))
        {
            return Err(StepRefused::NotALearner(*stranger));
        }
        // Whether any voter changes place at all.
        let coming: Vec<NodeId> = wanted
            .iter()
            .filter(|voter| !self.voters.contains(voter))
            .copied()
            .collect();
        let leaving: Vec<NodeId> = self.voters.difference(wanted).copied().collect();
        if coming.is_empty() && leaving.is_empty() {
            return Ok(None);
        }
        if !fresh {
            return Ok(Some(VoterStep::Probe));
        }
        // Every learner that is to come is looked at before a change is made: one
        // that did not catch up refuses the change. What was made before, in this
        // call, stays made: a learner that falls behind after another was made a
        // voter refuses the rest.
        if let Some(behind) = coming.iter().find(|voter| !caught_up.contains(voter)) {
            return Err(StepRefused::LearnerBehind(*behind));
        }
        if let Some(learner) = coming.first() {
            return Ok(Some(VoterStep::Add(*learner)));
        }
        // The leader is always there, so it is never among those that are gone, and
        // so is never taken before them.
        Ok(Some(VoterStep::Remove(
            leaving
                .iter()
                .find(|voter| !caught_up.contains(voter))
                .or_else(|| leaving.iter().find(|voter| **voter != leader))
                .or_else(|| leaving.first())
                .copied()
                .expect("a voter leaves"),
        )))
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use crate::id::NodeId;
    use crate::server::client_api::caught_up::CaughtUp;
    use crate::server::client_api::step_refused::StepRefused;
    use crate::server::client_api::voter_step::VoterStep;

    use super::Members;

    fn refused(refusal: StepRefused) -> Result<Option<VoterStep>, StepRefused> {
        Err(refusal)
    }

    fn ids(values: &[u64]) -> BTreeSet<NodeId> {
        values.iter().map(|value| NodeId::new(*value)).collect()
    }

    fn members(voters: &[u64], known: &[u64]) -> Members {
        Members {
            voters: ids(voters),
            known: ids(known),
        }
    }

    fn caught_up(values: &[u64]) -> CaughtUp {
        CaughtUp::from_ids(values.iter().map(|value| NodeId::new(*value)))
    }

    #[test]
    fn voters_come_first_and_each_has_to_be_a_member_that_caught_up() {
        let wanted = ids(&[1, 2, 3, 4, 5]);
        let leader = NodeId::new(1);
        let there = caught_up(&[1, 2, 3, 4, 5]);

        // 5 is a learner; 4 is nothing the cluster knows.
        let now = members(&[1, 2, 3], &[1, 2, 3, 5]);
        assert_eq!(
            now.next_step(&wanted, leader, &there, true),
            refused(StepRefused::NotALearner(NodeId::new(4)))
        );

        // Both are learners. Which of them is there is not known yet: an entry is
        // written to learn it before anything changes.
        let now = members(&[1, 2, 3], &[1, 2, 3, 4, 5]);
        assert_eq!(
            now.next_step(&wanted, leader, &there, false),
            Ok(Some(VoterStep::Probe))
        );

        // 5 has not replicated what the cluster committed. Nothing is changed for it:
        // a voter the cluster would have to wait for.
        assert_eq!(
            now.next_step(&wanted, leader, &caught_up(&[1, 2, 3, 4]), true),
            refused(StepRefused::LearnerBehind(NodeId::new(5)))
        );
        assert_eq!(
            now.next_step(&wanted, leader, &there, true),
            Ok(Some(VoterStep::Add(NodeId::new(4))))
        );
        let now = members(&[1, 2, 3, 4], &[1, 2, 3, 4, 5]);
        assert_eq!(
            now.next_step(&wanted, leader, &there, true),
            Ok(Some(VoterStep::Add(NodeId::new(5))))
        );

        // One comes and one goes: the one that comes is made a voter first. A bigger
        // cluster commits as easily as the smaller one did, and the other way round
        // is not so.
        let now = members(&[1, 2, 3], &[1, 2, 3, 4]);
        let swapped = ids(&[1, 2, 4]);
        assert_eq!(
            now.next_step(&swapped, leader, &caught_up(&[1, 2, 3, 4]), true),
            Ok(Some(VoterStep::Add(NodeId::new(4))))
        );
        let now = members(&[1, 2, 3, 4], &[1, 2, 3, 4]);
        assert_eq!(
            now.next_step(&swapped, leader, &caught_up(&[1, 2, 3, 4]), true),
            Ok(Some(VoterStep::Remove(NodeId::new(3))))
        );

        // The set asked for, in whatever order it was given, is no change at all, and
        // asks for no probe.
        let now = members(&[1, 2, 3, 4, 5], &[1, 2, 3, 4, 5]);
        let asked_last_first: BTreeSet<NodeId> = wanted.iter().rev().copied().collect();
        assert_eq!(
            now.next_step(&asked_last_first, leader, &caught_up(&[]), false),
            Ok(None)
        );
    }

    #[test]
    fn a_voter_that_is_gone_goes_first_and_one_that_is_there_only_once_it_is_known() {
        let wanted = ids(&[3]);
        let leader = NodeId::new(3);
        let now = members(&[1, 2, 3], &[1, 2, 3]);

        // Not knowing which are there, nothing is taken out: an entry is written to
        // learn it.
        assert_eq!(
            now.next_step(&wanted, leader, &caught_up(&[1, 2, 3]), false),
            Ok(Some(VoterStep::Probe))
        );

        // 2 is gone: it goes before 1, though 1 is the lower id.
        assert_eq!(
            now.next_step(&wanted, leader, &caught_up(&[1, 3]), true),
            Ok(Some(VoterStep::Remove(NodeId::new(2))))
        );
        // Both are there: the lowest id goes.
        assert_eq!(
            now.next_step(&wanted, leader, &caught_up(&[1, 2, 3]), true),
            Ok(Some(VoterStep::Remove(NodeId::new(1))))
        );

        // The node that leads goes last. Here 2 leads, with itself and 3 to go and
        // both there: 3 goes before it, though it is the higher id.
        let now = members(&[1, 2, 3], &[1, 2, 3]);
        assert_eq!(
            now.next_step(&ids(&[1]), NodeId::new(2), &caught_up(&[1, 2, 3]), true),
            Ok(Some(VoterStep::Remove(NodeId::new(3))))
        );
        let now = members(&[1, 2], &[1, 2]);
        assert_eq!(
            now.next_step(&ids(&[1]), NodeId::new(2), &caught_up(&[1, 2]), true),
            Ok(Some(VoterStep::Remove(NodeId::new(2))))
        );

        // And it goes last however many are gone.
        let now = members(&[1, 2, 3], &[1, 2, 3]);
        assert_eq!(
            now.next_step(&ids(&[1]), NodeId::new(1), &caught_up(&[1]), true),
            Ok(Some(VoterStep::Remove(NodeId::new(2))))
        );
        let now = members(&[1, 3], &[1, 3]);
        assert_eq!(
            now.next_step(&ids(&[1]), NodeId::new(1), &caught_up(&[1]), true),
            Ok(Some(VoterStep::Remove(NodeId::new(3))))
        );
        let now = members(&[1], &[1]);
        assert_eq!(
            now.next_step(&ids(&[1]), NodeId::new(1), &caught_up(&[1]), true),
            Ok(None)
        );

        // The set asked for, in whatever order it was given, is no change at all.
        let now = members(&[3, 4], &[3, 4]);
        assert_eq!(
            now.next_step(&ids(&[4, 3]), NodeId::new(4), &caught_up(&[3, 4]), false),
            Ok(None)
        );
    }
}
