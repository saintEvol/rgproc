use std::fmt;

use libp2p::Multiaddr;
use libp2p::PeerId;

/// Why a peer could not be reached.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DialError {
    /// The peer is not one this node trusts.
    NotTrusted(PeerId),
    /// No address led to a connection with the peer.
    Unreachable {
        /// The peer that was dialled.
        peer: PeerId,
        /// The addresses that were tried.
        addresses: Vec<Multiaddr>,
    },
}

impl fmt::Display for DialError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotTrusted(peer) => write!(f, "peer {peer} is not trusted"),
            Self::Unreachable { peer, addresses } => {
                write!(f, "peer {peer} is unreachable at {addresses:?}")
            }
        }
    }
}

impl std::error::Error for DialError {}
