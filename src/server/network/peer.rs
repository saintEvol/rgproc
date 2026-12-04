use serde::Deserialize;
use serde::Serialize;

use crate::protocol::VoterEndpoint;

/// How to reach one voter, as the Raft membership keeps it.
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Peer {
    /// The listener for Raft RPC, as `host:port`.
    pub raft_addr: String,
    /// The listener for clients and management, as `host:port`.
    pub client_addr: String,
}

impl From<VoterEndpoint> for Peer {
    fn from(voter: VoterEndpoint) -> Self {
        Self {
            raft_addr: voter.raft_addr,
            client_addr: voter.client_addr,
        }
    }
}
