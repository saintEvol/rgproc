use serde::Deserialize;
use serde::Serialize;

use crate::id::ClusterId;
use crate::protocol::VoterEndpoint;
use crate::server::state_machine::LeasePolicy;

/// Hand the identity, the lease policy and the initial voter configuration to an empty
/// node.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BootstrapRequest {
    pub cluster: ClusterId,
    pub lease: LeasePolicy,
    pub voters: Vec<VoterEndpoint>,
}
