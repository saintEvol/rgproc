use libp2p::Multiaddr;
use libp2p::PeerId;
use serde::Deserialize;
use serde::Serialize;

use crate::id::Target;
use crate::kameo_remote::kameo_address_error::KameoAddressError;

/// What the endpoint description of a Kameo actor holds, as the directory stores it.
///
/// The remote reference of Kameo encodes only the actor id. The actor type, the peers
/// allowed to call and the addressing therefore travel next to it, and the caller
/// verifies that they agree with the reference.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct KameoAddress {
    /// The `REMOTE_ID` of the actor type, which the caller compares with its own.
    pub actor: String,
    /// The peer the actor runs on.
    pub peer: String,
    /// The peers allowed to call the actor, as base58 peer ids.
    pub allowed_peers: Vec<String>,
    /// Where the peer is reached, as multiaddrs.
    pub addresses: Vec<String>,
    /// The native `RemoteActorRef` of Kameo, encoded with MessagePack and the serde of
    /// Kameo.
    pub reference: Vec<u8>,
    /// The process start and the activation the endpoint reaches.
    pub target: Target,
}

impl KameoAddress {
    /// The description of one activation of an actor.
    pub fn new(
        actor: &str,
        peer: &PeerId,
        allowed_peers: &[PeerId],
        addresses: &[Multiaddr],
        reference: Vec<u8>,
        target: Target,
    ) -> Self {
        Self {
            actor: actor.to_owned(),
            peer: peer.to_string(),
            allowed_peers: allowed_peers.iter().map(ToString::to_string).collect(),
            addresses: addresses.iter().map(ToString::to_string).collect(),
            reference,
            target,
        }
    }

    /// The peer the actor runs on.
    pub fn peer(&self) -> Result<PeerId, KameoAddressError> {
        self.peer
            .parse()
            .map_err(|_| KameoAddressError::Peer(self.peer.clone()))
    }

    /// The peers allowed to call the actor.
    pub fn allowed_peers(&self) -> Result<Vec<PeerId>, KameoAddressError> {
        self.allowed_peers
            .iter()
            .map(|peer| {
                peer.parse()
                    .map_err(|_| KameoAddressError::Peer(peer.clone()))
            })
            .collect()
    }

    /// Where the peer is reached.
    pub fn addresses(&self) -> Result<Vec<Multiaddr>, KameoAddressError> {
        self.addresses
            .iter()
            .map(|address| {
                address
                    .parse()
                    .map_err(|_| KameoAddressError::Address(address.clone()))
            })
            .collect()
    }

    /// The target the endpoint reaches.
    pub fn target(&self) -> Target {
        self.target
    }
}
