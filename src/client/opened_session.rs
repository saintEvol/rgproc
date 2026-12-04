use crate::id::BootId;
use crate::server::state_machine::LeasePolicy;

/// A session the directory opened, before any name is claimed.
pub(crate) struct OpenedSession {
    pub(crate) session: crate::id::SessionId,
    pub(crate) boot: BootId,
    pub(crate) lease: LeasePolicy,
}
