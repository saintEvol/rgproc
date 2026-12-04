use std::path::PathBuf;

use libp2p::Multiaddr;
use libp2p::PeerId;
use libp2p::multiaddr::Protocol;

use super::swarm_error::SwarmError;

/// How the Kameo swarm of this node is set up.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SwarmConfig {
    /// The file holding the private key of this peer, created when absent. A
    /// deployment keeps it, so that a restart is the same peer.
    pub peer_key: PathBuf,
    /// The multiaddrs this node listens on.
    pub listen: Vec<Multiaddr>,
    /// The multiaddrs other nodes reach this one on. When empty, the addresses it
    /// listens on are published.
    pub advertised: Vec<Multiaddr>,
    /// The peers this node connects to and accepts connections from. Every other peer
    /// is refused: the key of a peer is what authenticates a node.
    pub trusted_peers: Vec<PeerId>,
}

impl SwarmConfig {
    /// Whether the configuration can start a swarm.
    pub(super) fn validate(&self) -> Result<(), SwarmError> {
        if self.listen.is_empty() {
            return Err(SwarmError::InvalidConfig(
                "no listen address is given for the Kameo swarm".into(),
            ));
        }
        // A listener that stands for every interface names none of them: published as
        // the address of this node, it would tell no node where to connect.
        if self.advertised.is_empty() && self.listen.iter().any(names_every_interface) {
            return Err(SwarmError::InvalidConfig(
                "the swarm listens on an address that names every interface: say in `advertised` where other nodes reach this one".into(),
            ));
        }
        Ok(())
    }
}

/// Whether `address` stands for every interface of its kind, so that it names none.
fn names_every_interface(address: &Multiaddr) -> bool {
    address.iter().any(|protocol| match protocol {
        Protocol::Ip4(ip) => ip.is_unspecified(),
        Protocol::Ip6(ip) => ip.is_unspecified(),
        _ => false,
    })
}
