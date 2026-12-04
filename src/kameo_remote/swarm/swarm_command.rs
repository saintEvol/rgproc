use std::collections::VecDeque;

use libp2p::Multiaddr;
use libp2p::PeerId;
use tokio::sync::oneshot;

use super::dial_error::DialError;

/// What a handle asks the driver of the swarm.
pub(crate) enum SwarmCommand {
    /// Connect to a peer through one of its addresses.
    Dial {
        peer: PeerId,
        addresses: VecDeque<Multiaddr>,
        reply: oneshot::Sender<Result<(), DialError>>,
    },
}
