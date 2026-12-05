use crate::holder::BootKey;
use crate::id::BootId;
use crate::server::state_machine::LeasePolicy;

/// A session the directory opened, before any name is claimed.
pub(crate) struct OpenedSession {
    pub(crate) session: crate::id::SessionId,
    pub(crate) boot: BootId,
    pub(crate) lease: LeasePolicy,
    /// The key the session is bound to. The process signs what it sends for the session
    /// with it, and proves itself with it to a resource.
    pub(crate) key: BootKey,
}
