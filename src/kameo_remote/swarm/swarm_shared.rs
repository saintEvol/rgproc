use std::collections::BTreeSet;

use libp2p::Multiaddr;
use libp2p::PeerId;
use tokio::sync::mpsc;
use tokio::sync::watch;

use super::swarm_command::SwarmCommand;

/// What every handle of the swarm of this node shares.
#[derive(Debug)]
pub(crate) struct SwarmShared {
    pub(crate) peer: PeerId,
    pub(crate) trusted: BTreeSet<PeerId>,
    pub(crate) advertised: Vec<Multiaddr>,
    pub(crate) commands: mpsc::Sender<SwarmCommand>,
    pub(crate) running: watch::Receiver<bool>,
}
