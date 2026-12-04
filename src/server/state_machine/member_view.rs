use serde::Deserialize;
use serde::Serialize;

use crate::endpoint::EndpointSpec;
use crate::id::BootId;
use crate::id::SessionId;
use crate::resource::GrantFence;

use crate::server::state_machine::MemberPhase;
use crate::server::state_machine::MemberRecord;

/// One holder of a name as the directory sees it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemberView {
    pub session: SessionId,
    pub boot: BootId,
    pub phase: MemberPhase,
    pub fence: GrantFence,
    pub endpoints: Vec<EndpointSpec>,
}

impl MemberView {
    pub(super) fn of(member: &MemberRecord) -> Self {
        Self {
            session: member.session,
            boot: member.boot,
            phase: member.phase,
            fence: member.fence.clone(),
            endpoints: member.endpoints.values().cloned().collect(),
        }
    }
}
