use std::collections::BTreeMap;

use libp2p::PeerId;
use tokio::sync::mpsc;

use rgproc::endpoint::EndpointSlot;
use rgproc::id::BootId;
use rgproc::id::Principal;
use rgproc::kameo_remote::KameoBridge;
use rgproc::registration::Ownership;
use rgproc::registration::Registration;
use rgproc::resource::GrantFence;
use rgproc::resource::ResourceName;

use super::service_event::ServiceEvent;

/// What the manager of the service is started with.
#[derive(Clone, Debug)]
pub struct ManagerArgs {
    /// The session that holds the name. It stays with the manager, which is the only
    /// one publishing and withdrawing endpoints for it.
    pub registration: Registration,
    pub resource: ResourceName,
    /// The slot the gateway is published in.
    pub slot: EndpointSlot,
    pub bridge: KameoBridge,
    pub boot: BootId,
    pub grant: GrantFence,
    pub ownership: Ownership,
    /// The peer keys and principals allowed to call the service.
    pub callers: BTreeMap<PeerId, Principal>,
    /// Where the manager reports what it did.
    pub events: mpsc::UnboundedSender<ServiceEvent>,
}
