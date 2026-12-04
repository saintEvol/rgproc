use libp2p::PeerId;

/// Why a business message could not be signed or authenticated.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum MessageAuthenticationError {
    #[error("could not encode the business message: {0}")]
    Encode(String),
    #[error("could not sign the business message: {0}")]
    Sign(String),
    #[error("the caller's public key is invalid")]
    InvalidKey,
    #[error("peer {peer} is not authorized for this message")]
    Unauthorized { peer: PeerId },
    #[error("the business message signature is invalid")]
    InvalidSignature,
    #[error("could not decode the signed business message: {0}")]
    Decode(String),
}
