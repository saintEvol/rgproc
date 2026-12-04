use serde::Serialize;

use rgproc::id::BootId;
use rgproc::id::SessionId;
use rgproc::resource::ResourceName;

/// The service process holds its name and is about to publish its actors.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Serving {
    /// The peer of the Kameo swarm of the process, as base58.
    pub peer: String,
    /// The process start, which every activation it publishes belongs to.
    pub boot: BootId,
    pub resource: ResourceName,
    pub session: SessionId,
}
