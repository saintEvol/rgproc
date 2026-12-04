use std::collections::BTreeMap;

use libp2p::PeerId;
use rgproc::id::BootId;
use rgproc::id::Principal;
use rgproc::registration::Ownership;
use rgproc::resource::GrantFence;

use super::service_manager::ServiceManager;

/// What a gateway is started with.
///
/// It carries no endpoint id: every activation mints its own in `on_start`, so a
/// restarted gateway is never reachable under the id of the one it replaces.
#[derive(Clone, Debug)]
pub struct GatewayArgs {
    pub manager: kameo::actor::ActorRef<ServiceManager>,
    pub boot: BootId,
    pub grant: GrantFence,
    pub ownership: Ownership,
    /// The peer keys and principals allowed to call the service.
    pub callers: BTreeMap<PeerId, Principal>,
}
