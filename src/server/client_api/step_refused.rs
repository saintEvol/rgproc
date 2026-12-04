//! Why the next step towards a set of voters cannot be made.

use crate::id::NodeId;

/// A refusal of the change, as the rule for the next step gives it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum StepRefused {
    /// A voter that should come is no member of the cluster: it has to be added as a
    /// learner first.
    NotALearner(NodeId),

    /// A learner that should come did not replicate what the cluster committed. It
    /// may be a moment behind an entry that just committed, or gone.
    LearnerBehind(NodeId),
}
