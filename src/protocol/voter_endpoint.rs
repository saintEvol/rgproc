use serde::Deserialize;
use serde::Serialize;

use crate::host_port::is_host_port;
use crate::id::NodeId;
use crate::validation_error::ValidationError;

/// The longest an address of a voter may be: a host name at its longest, and a port.
pub const MAX_ADDRESS_BYTES: usize = 262;

/// How to reach one voter: its Raft listener and its client listener, as `host:port`.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct VoterEndpoint {
    pub node_id: NodeId,
    pub raft_addr: String,
    pub client_addr: String,
}

impl VoterEndpoint {
    /// Whether both addresses of the voter name a node.
    ///
    /// They travel in the membership of the cluster, which every voter keeps and
    /// replicates, and one of them is dialed for every Raft RPC. An address that names
    /// no node, or one so long that the entry it is in fits in no replication request,
    /// is refused before it enters anywhere.
    pub fn check(&self) -> Result<(), ValidationError> {
        check_address("Raft listener of a voter", &self.raft_addr)?;
        check_address("client listener of a voter", &self.client_addr)
    }
}

/// Whether `address` is a `host:port` address within the length a membership entry keeps.
fn check_address(kind: &'static str, address: &str) -> Result<(), ValidationError> {
    if address.len() > MAX_ADDRESS_BYTES {
        return Err(ValidationError::new(
            kind,
            format!(
                "is {} bytes, more than the maximum of {MAX_ADDRESS_BYTES}",
                address.len()
            ),
        ));
    }
    if !is_host_port(address) {
        return Err(ValidationError::new(kind, "is not a host and a port"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use crate::id::NodeId;
    use crate::protocol::VoterEndpoint;

    fn voter(raft_addr: &str, client_addr: &str) -> VoterEndpoint {
        VoterEndpoint {
            node_id: NodeId::new(1),
            raft_addr: raft_addr.to_owned(),
            client_addr: client_addr.to_owned(),
        }
    }

    #[test]
    fn a_voter_is_reached_through_two_addresses_that_name_nodes() {
        assert!(
            voter("127.0.0.1:7000", "directory.example:443")
                .check()
                .is_ok()
        );
        assert!(voter("[::1]:7000", "[::1]:7001").check().is_ok());

        // No port, no host, or something in it that would send a request elsewhere.
        let refused = voter("directory.example", "127.0.0.1:7000").check();
        assert!(refused.is_err());
        assert!(voter("127.0.0.1:7000", ":443").check().is_err());
        assert!(voter("127.0.0.1:7000/", "127.0.0.1:7000").check().is_err());
        assert!(voter("127.0.0.1:7000?x", "127.0.0.1:7000").check().is_err());
        assert!(
            voter("127.0.0.1:7000", "elsewhere:443@directory")
                .check()
                .is_err()
        );

        // An address as long as a membership entry could not replicate.
        let long = format!("{}.example:7000", "a".repeat(300));
        let refused = voter(&long, "127.0.0.1:7000").check();
        let refused = refused.expect_err("too long for a membership entry");
        assert!(
            refused.to_string().contains("more than the maximum"),
            "{refused}"
        );
    }
}
