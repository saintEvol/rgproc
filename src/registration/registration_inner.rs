use std::collections::BTreeMap;

use tokio::sync::mpsc;

use crate::holder::BootKey;
use crate::id::BootId;
use crate::id::SessionId;
use crate::registration::drain_intents::DrainIntents;
use crate::registration::driver_request::DriverRequest;
use crate::registration::ownership::Ownership;
use crate::registration::session_end::SessionEnd;
use crate::resource::GrantFence;
use crate::resource::Hold;
use crate::resource::ResourceName;

/// What every clone of one registration shares.
#[derive(Debug)]
pub(crate) struct RegistrationInner {
    pub(crate) session: SessionId,
    pub(crate) boot: BootId,
    /// The key the session is bound to, with which it proves itself.
    pub(crate) key: BootKey,
    /// The names the session acquired, in the order of its `AcquireAll`.
    pub(crate) holds: Vec<Hold>,
    pub(crate) grants: BTreeMap<ResourceName, GrantFence>,
    pub(crate) requests: mpsc::Sender<DriverRequest>,
    pub(crate) ownership: Ownership,
    /// The drains the holder asked for, received by the driver or not.
    pub(crate) drains: DrainIntents,
    /// How the driver ended the session.
    pub(crate) end: SessionEnd,
}
