use std::fmt;
use std::io;

/// Why the peer key of this node could not be read or written.
#[derive(Debug)]
pub enum PeerKeyError {
    /// The key file cannot be read or written.
    Io(io::Error),
    /// The file holds something that is not an ed25519 key.
    Invalid,
}

impl fmt::Display for PeerKeyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(error) => write!(f, "the peer key file cannot be used: {error}"),
            Self::Invalid => write!(f, "the peer key file holds no ed25519 key"),
        }
    }
}

impl std::error::Error for PeerKeyError {}

impl From<io::Error> for PeerKeyError {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}
