use serde::Deserialize;
use serde::Serialize;

use crate::id::BootId;
use crate::id::Principal;
use crate::id::RenewRound;
use crate::id::Revision;
use crate::id::SessionId;

use crate::server::state_machine::AppliedCommand;
use crate::server::state_machine::SessionPhase;

/// What the directory keeps about one open session.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionState {
    pub(super) id: SessionId,
    pub(super) principal: Principal,
    pub(super) boot: BootId,
    pub(super) phase: SessionPhase,
    /// The log position of the last applied `Open` or effective `Renew`.
    pub(super) renew_revision: Revision,
    /// The highest renew round applied since the last `Open` of the session: a repeated
    /// `Open` starts the rounds again.
    pub(super) renew_round: RenewRound,
    /// The latest sequenced command applied and its reply.
    pub(super) last_command: Option<AppliedCommand>,
}

impl SessionState {
    /// The session `id`, bound to `principal` and `boot`, opened by the entry at `log_position`.
    pub(super) fn opened(
        id: SessionId,
        principal: Principal,
        boot: BootId,
        log_position: Revision,
    ) -> Self {
        Self {
            id,
            principal,
            boot,
            phase: SessionPhase::Open,
            renew_revision: log_position,
            renew_round: RenewRound::BEFORE_FIRST,
            last_command: None,
        }
    }
}
