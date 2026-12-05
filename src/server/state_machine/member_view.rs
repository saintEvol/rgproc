use serde::Deserialize;
use serde::Serialize;

use crate::endpoint::EndpointSpec;
use crate::holder::HolderKey;
use crate::id::BootId;
use crate::id::Principal;
use crate::id::SessionId;
use crate::resource::GrantFence;

use crate::server::state_machine::MemberPhase;
use crate::server::state_machine::MemberRecord;
use crate::server::state_machine::SessionState;

/// One holder of a name as the directory sees it, with the principal and the key of the
/// session behind it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemberView {
    pub session: SessionId,
    pub boot: BootId,
    /// The principal the session is bound to.
    pub principal: Principal,
    pub phase: MemberPhase,
    /// The key the session is bound to, if it is bound to one.
    pub holder: Option<HolderKey>,
    pub fence: GrantFence,
    pub endpoints: Vec<EndpointSpec>,
}

impl MemberView {
    pub(super) fn of(member: &MemberRecord, session: &SessionState) -> Self {
        Self {
            session: member.session,
            boot: member.boot,
            principal: session.principal.clone(),
            phase: member.phase,
            holder: session.holder,
            fence: member.fence.clone(),
            endpoints: member.endpoints.values().cloned().collect(),
        }
    }
}
