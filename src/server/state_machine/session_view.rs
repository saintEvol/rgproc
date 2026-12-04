use serde::Deserialize;
use serde::Serialize;

use crate::id::BootId;
use crate::id::Principal;
use crate::id::Revision;
use crate::id::SessionId;

use crate::server::state_machine::SessionPhase;
use crate::server::state_machine::SessionState;

/// An open session as the directory sees it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionView {
    pub session: SessionId,
    pub principal: Principal,
    pub boot: BootId,
    pub phase: SessionPhase,
    /// The log position of the last applied `Open` or effective `Renew`.
    pub renew_revision: Revision,
}

impl SessionView {
    pub(super) fn of(state: &SessionState) -> Self {
        Self {
            session: state.id,
            principal: state.principal.clone(),
            boot: state.boot,
            phase: state.phase,
            renew_revision: state.renew_revision,
        }
    }
}
