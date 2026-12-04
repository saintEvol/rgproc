//! Publishing a Kameo actor behind a directory target, and turning the target a lookup
//! returns into the actor to call.

use kameo::actor::Actor;
use kameo::actor::ActorRef;
use kameo::actor::RemoteActorRef;
use kameo::remote::RemoteActor;
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::endpoint::EndpointAddress;
use crate::endpoint::EndpointDescription;
use crate::endpoint::EndpointProtocol;
use crate::endpoint::EndpointSlot;
use crate::endpoint::EndpointSpec;
use crate::id::Target;
use crate::kameo_remote::BridgeError;
use crate::kameo_remote::KameoAddress;
use crate::kameo_remote::KameoSwarm;
use crate::kameo_remote::ResolvedRoute;
use crate::server::state_machine::Located;

/// The name of the endpoint protocol this adapter publishes.
pub const PROTOCOL: &str = "kameo-remote";

/// Publishes Kameo actors behind directory targets, and resolves directory targets
/// into Kameo actors.
///
/// The directory is looked up once. The call itself travels directly between two Kameo
/// nodes, so the global name is not arbitrated a second time in a DHT.
#[derive(Clone, Debug)]
pub struct KameoBridge {
    swarm: KameoSwarm,
}

impl KameoBridge {
    /// A bridge over the swarm of this node.
    pub fn new(swarm: KameoSwarm) -> Self {
        Self { swarm }
    }

    /// The swarm the endpoint descriptions are published for.
    pub fn swarm(&self) -> &KameoSwarm {
        &self.swarm
    }

    /// The endpoint description of one activation of `actor`.
    ///
    /// `target` names the activation: the process start and the endpoint id the actor
    /// minted when it started. The description carries the type of the actor, the peers
    /// allowed to call it, the addressing of this node and the native remote reference
    /// of Kameo, encoded with MessagePack and the serde of Kameo. Registering the
    /// reference makes Kameo keep only a weak reference to the actor for inbound
    /// messages.
    pub async fn endpoint<A>(
        &self,
        actor: &ActorRef<A>,
        target: Target,
        slot: EndpointSlot,
    ) -> Result<EndpointSpec, BridgeError>
    where
        A: Actor + RemoteActor,
    {
        if !self.swarm.is_running() {
            return Err(BridgeError::SwarmNotRunning);
        }
        if !actor.is_alive() {
            return Err(BridgeError::ActorNotRunning);
        }
        let reference = actor.into_remote_ref().await;
        let address = KameoAddress::new(
            A::REMOTE_ID,
            &self.swarm.peer_id(),
            &self.swarm.trusted_peers(),
            self.swarm.advertised(),
            encode(&reference)?,
            target,
        );
        let text = encode_json(&address)?;
        // Said here, where the cause is: too many allowed peers or addresses. Read
        // back from the directory it would only be a description that does not decode.
        if text.len() > EndpointAddress::MAX_BYTES {
            return Err(BridgeError::TooLarge {
                bytes: text.len(),
                at_most: EndpointAddress::MAX_BYTES,
            });
        }
        let description = EndpointDescription::new(protocol(), EndpointAddress::parse(&text)?);
        Ok(EndpointSpec::new(slot, target, description))
    }

    /// The Kameo actor behind `slot` of a located member.
    ///
    /// The slot has to speak the Kameo protocol and hold an actor of type `A`. The
    /// description has to belong to the process start the lookup returned, and has to
    /// allow this node to call. The reference is restored with the serde of Kameo, and
    /// the peer inside it has to be the peer the description advertises: the reference
    /// alone encodes only an actor id.
    pub fn resolve<A>(
        &self,
        member: &Located,
        slot: &EndpointSlot,
    ) -> Result<ResolvedRoute<A>, BridgeError>
    where
        A: Actor + RemoteActor,
    {
        let endpoint = member
            .endpoints
            .iter()
            .find(|endpoint| &endpoint.slot == slot)
            .ok_or(BridgeError::NoEndpoint)?;
        if endpoint.description.protocol.as_str() != PROTOCOL {
            return Err(BridgeError::OtherProtocol {
                protocol: endpoint.description.protocol.as_str().to_owned(),
            });
        }
        let address: KameoAddress = decode_json(endpoint.description.address.as_str())?;
        if address.target.boot != member.boot {
            return Err(BridgeError::OtherBoot {
                lookup: member.boot,
                description: address.target.boot,
            });
        }
        if address.actor != A::REMOTE_ID {
            return Err(BridgeError::ActorTypeMismatch {
                expected: A::REMOTE_ID.to_owned(),
                advertised: address.actor,
            });
        }
        let peer = address.peer()?;
        let caller = self.swarm.peer_id();
        if !address.allowed_peers()?.contains(&caller) {
            return Err(BridgeError::Forbidden {
                caller: caller.to_string(),
                target: address.target,
            });
        }
        if !self.swarm.is_running() {
            return Err(BridgeError::SwarmNotRunning);
        }
        let actor: RemoteActorRef<A> = decode(&address.reference)?;
        // The reference encodes only the actor id. It has to name the peer the
        // description advertises, which is the one the connection is authenticated as.
        match actor.id().peer_id() {
            Some(embedded) if *embedded == peer => {}
            embedded => {
                return Err(BridgeError::PeerMismatch {
                    advertised: peer.to_string(),
                    reference: embedded.map(ToString::to_string),
                });
            }
        }
        Ok(ResolvedRoute {
            peer,
            addresses: address.addresses()?,
            target: address.target,
            actor,
        })
    }
}

/// The protocol tag of every endpoint this adapter publishes.
fn protocol() -> EndpointProtocol {
    EndpointProtocol::parse(PROTOCOL).expect("the protocol name of the adapter is valid")
}

/// Encode a native reference of Kameo with MessagePack and its serde.
fn encode<T: Serialize>(value: &T) -> Result<Vec<u8>, BridgeError> {
    rmp_serde::to_vec_named(value).map_err(undecodable)
}

/// Restore a native reference of Kameo from MessagePack.
fn decode<T: DeserializeOwned>(bytes: &[u8]) -> Result<T, BridgeError> {
    rmp_serde::from_slice(bytes).map_err(undecodable)
}

/// Encode an endpoint description as the bounded text the directory keeps.
fn encode_json<T: Serialize>(value: &T) -> Result<String, BridgeError> {
    serde_json::to_string(value).map_err(undecodable)
}

/// Read an endpoint description this adapter wrote.
fn decode_json<T: DeserializeOwned>(text: &str) -> Result<T, BridgeError> {
    serde_json::from_str(text).map_err(undecodable)
}

/// The error for something on the way to, or from, the wire that cannot be encoded or
/// decoded.
fn undecodable(error: impl std::fmt::Display) -> BridgeError {
    BridgeError::Undecodable {
        reason: error.to_string(),
    }
}
