use std::fmt;

/// Why a Kameo actor could not be published behind a directory target, or a
/// directory target could not be turned into a Kameo actor to call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BridgeError {
    /// The slot holds no endpoint: the holder published none, or withdrew it.
    NoEndpoint,
    /// The slot speaks another protocol than `kameo-remote`.
    OtherProtocol { protocol: String },
    /// The endpoint description is not one this adapter wrote.
    Undecodable { reason: String },
    /// A field of the description cannot be understood.
    Address(String),
    /// The description is longer than the directory keeps. It names every peer allowed
    /// to call and every address, so fewer of either make it shorter.
    TooLarge {
        /// How long the description is.
        bytes: usize,
        /// The longest description the directory keeps.
        at_most: usize,
    },
    /// The endpoint belongs to another process start than the lookup returned.
    OtherBoot {
        /// The process start the lookup returned.
        lookup: crate::id::BootId,
        /// The process start the description names.
        description: crate::id::BootId,
    },
    /// The slot is held by an actor of another type than the caller asked for.
    ActorTypeMismatch {
        /// The type the caller asked for.
        expected: String,
        /// The type the endpoint was published as.
        advertised: String,
    },
    /// The peer inside the remote reference is not the peer the description advertises.
    /// The description is inconsistent and must not be used.
    PeerMismatch {
        /// The peer the description advertises.
        advertised: String,
        /// The peer the remote reference names, when it names one.
        reference: Option<String>,
    },
    /// This node is not allowed to call the actor.
    Forbidden {
        /// This node.
        caller: String,
        /// The endpoint that refuses it.
        target: crate::id::Target,
    },
    /// The swarm of Kameo is not running in this process, so no remote reference can be
    /// built or read.
    SwarmNotRunning,
    /// The actor is not running, so Kameo has no reference to it.
    ActorNotRunning,
}

impl fmt::Display for BridgeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NoEndpoint => write!(f, "the slot holds no endpoint"),
            Self::OtherProtocol { protocol } => {
                write!(f, "the slot speaks {protocol:?}, not the Kameo protocol")
            }
            Self::Undecodable { reason } => {
                write!(f, "the endpoint description cannot be decoded: {reason}")
            }
            Self::Address(reason) => write!(f, "the endpoint description is invalid: {reason}"),
            Self::TooLarge { bytes, at_most } => write!(
                f,
                "the endpoint description is {bytes} bytes, and the directory keeps at most {at_most}"
            ),
            Self::OtherBoot {
                lookup,
                description,
            } => write!(
                f,
                "the endpoint belongs to process start {description}, the lookup returned {lookup}"
            ),
            Self::ActorTypeMismatch {
                expected,
                advertised,
            } => write!(
                f,
                "the slot holds an actor of type {advertised:?}, the caller expected {expected:?}"
            ),
            Self::PeerMismatch {
                advertised,
                reference,
            } => match reference {
                Some(reference) => write!(
                    f,
                    "the description advertises peer {advertised} but its reference names {reference}"
                ),
                None => write!(
                    f,
                    "the description advertises peer {advertised} but its reference names none"
                ),
            },
            Self::Forbidden { caller, target } => write!(
                f,
                "peer {caller} is not allowed to call the endpoint of {target}"
            ),
            Self::SwarmNotRunning => {
                write!(f, "the Kameo swarm is not running in this process")
            }
            Self::ActorNotRunning => write!(f, "the actor is not running"),
        }
    }
}

impl std::error::Error for BridgeError {}

impl From<crate::validation_error::ValidationError> for BridgeError {
    fn from(error: crate::validation_error::ValidationError) -> Self {
        Self::Undecodable {
            reason: error.to_string(),
        }
    }
}

impl From<crate::kameo_remote::kameo_address_error::KameoAddressError> for BridgeError {
    fn from(error: crate::kameo_remote::kameo_address_error::KameoAddressError) -> Self {
        Self::Address(error.to_string())
    }
}
