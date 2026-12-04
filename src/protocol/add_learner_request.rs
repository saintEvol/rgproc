use serde::Deserialize;
use serde::Serialize;

use crate::id::ClusterId;
use crate::protocol::VoterEndpoint;

/// Add a voter as a learner, which the node waits for to catch up.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AddLearnerRequest {
    pub cluster: ClusterId,
    pub voter: VoterEndpoint,
}
