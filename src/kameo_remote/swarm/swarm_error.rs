use std::fmt;
use std::io;

use super::peer_key_error::PeerKeyError;

/// Why the Kameo swarm could not start.
#[derive(Debug)]
pub enum SwarmError {
    /// A file could not be read or written.
    Io(io::Error),
    /// The key file cannot be used.
    Key(PeerKeyError),
    /// The configuration cannot start a swarm.
    InvalidConfig(String),
    /// libp2p could not build the transport or the behaviour.
    Transport(String),
    /// Another swarm already took the global remote registry of Kameo in this process.
    AlreadyBootstrapped,
    /// This node did not confirm that it listens.
    NotListening,
}

impl fmt::Display for SwarmError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(error) => write!(f, "a file operation failed: {error}"),
            Self::Key(error) => write!(f, "{error}"),
            Self::InvalidConfig(reason) => {
                write!(f, "the swarm configuration is invalid: {reason}")
            }
            Self::Transport(reason) => write!(f, "the libp2p swarm cannot be built: {reason}"),
            Self::AlreadyBootstrapped => {
                write!(f, "another Kameo swarm already runs in this process")
            }
            Self::NotListening => write!(f, "the Kameo swarm did not confirm a listen address"),
        }
    }
}

impl std::error::Error for SwarmError {}

impl From<io::Error> for SwarmError {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

impl From<PeerKeyError> for SwarmError {
    fn from(error: PeerKeyError) -> Self {
        Self::Key(error)
    }
}
