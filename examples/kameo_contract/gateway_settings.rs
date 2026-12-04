use std::collections::BTreeMap;

use libp2p::PeerId;
use rgproc::id::BootId;
use rgproc::id::Principal;
use rgproc::registration::Ownership;
use rgproc::resource::GrantFence;

/// What every gateway of the service is started with, besides the manager that
/// supervises it.
///
/// It carries no endpoint id: each activation mints its own when it starts.
#[derive(Clone, Debug)]
pub struct GatewaySettings {
    /// The process start the gateway belongs to.
    pub boot: BootId,
    /// The grant of the name. A replaced gateway keeps it.
    pub grant: GrantFence,
    /// The local admission gate of the session. A replaced gateway inherits it, closed
    /// or open.
    pub ownership: Ownership,
    /// The peer keys and principals allowed to call the service.
    pub callers: BTreeMap<PeerId, Principal>,
}
