use serde::Deserialize;
use serde::Serialize;

use crate::id::ClusterId;
use crate::id::NodeId;

/// Replace the set of voters. A voter that is not a member yet has to be added as a
/// learner first.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChangeVotersRequest {
    pub cluster: ClusterId,
    pub voters: Vec<NodeId>,
}
