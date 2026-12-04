use kameo::actor::Actor;
use kameo::actor::RemoteActorRef;
use libp2p::Multiaddr;
use libp2p::PeerId;

use crate::id::Target;

/// The actor a lookup returned, as the caller reaches it.
#[derive(Debug, Clone)]
pub struct ResolvedRoute<A: Actor> {
    /// The peer the actor runs on. The connection to it is authenticated by its key.
    pub peer: PeerId,
    /// Where the peer is reached.
    pub addresses: Vec<Multiaddr>,
    /// The activation a call has to name. The handler of the actor refuses a call that
    /// names another one.
    pub target: Target,
    /// The native remote reference of Kameo, restored with its own serde.
    pub actor: RemoteActorRef<A>,
}
