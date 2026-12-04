use std::fmt;

/// A field of a Kameo endpoint description that cannot be understood.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum KameoAddressError {
    /// Not a peer id.
    Peer(String),
    /// Not a multiaddr.
    Address(String),
}

impl fmt::Display for KameoAddressError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Peer(peer) => write!(f, "{peer:?} is not a peer id"),
            Self::Address(address) => write!(f, "{address:?} is not a multiaddr"),
        }
    }
}

impl std::error::Error for KameoAddressError {}
