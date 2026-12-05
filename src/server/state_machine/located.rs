use serde::Deserialize;
use serde::Serialize;

use crate::endpoint::EndpointSpec;
use crate::holder::HolderKey;
use crate::id::BootId;
use crate::id::Principal;
use crate::id::Revision;
use crate::id::SessionId;
use crate::resource::GrantFence;

use crate::server::state_machine::MemberPhase;
use crate::server::state_machine::MemberRecord;
use crate::server::state_machine::SessionState;

/// One ready holder as a lookup returns it.
///
/// It says who is behind the holder: the principal the session was opened for, the
/// process start, and the key the session is bound to. A resource that is to take writes
/// from the holder proves the holder against these, with
/// [`verify_activation`](crate::holder::verify_activation).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Located {
    /// The log position the directory view was read at.
    pub revision: Revision,
    pub session: SessionId,
    pub boot: BootId,
    /// The principal the session is bound to.
    pub principal: Principal,
    pub phase: MemberPhase,
    /// The key the session is bound to, if it is bound to one.
    pub holder: Option<HolderKey>,
    /// The grant that applies to this holder.
    pub fence: GrantFence,
    pub endpoints: Vec<EndpointSpec>,
}

impl Located {
    pub(super) fn of(member: &MemberRecord, session: &SessionState, revision: Revision) -> Self {
        Self {
            revision,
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
