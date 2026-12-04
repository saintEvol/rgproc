use tokio::time::Instant;

use crate::id::Revision;
use crate::id::SessionId;
use crate::server::state_machine::Command;

/// The lease of one session as the leader observes it.
#[derive(Debug)]
pub(super) struct Lease {
    /// The renew revision the session was last seen at. A reclaim names it.
    pub(super) revision: Revision,
    /// When the observation window of the session runs out.
    pub(super) deadline: Instant,
}

impl Lease {
    pub(super) fn new(revision: Revision, deadline: Instant) -> Self {
        Self { revision, deadline }
    }

    /// The proposal that reclaims the session, unless a renew or a repeated `Open`
    /// moved it first.
    pub(super) fn reclaim(&self, session: SessionId) -> Command {
        Command::ExpireIf {
            session,
            expected_renew_revision: self.revision,
        }
    }
}
