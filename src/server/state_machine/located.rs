use serde::Deserialize;
use serde::Serialize;

use crate::endpoint::EndpointSpec;
use crate::id::BootId;
use crate::id::Revision;
use crate::id::SessionId;
use crate::resource::GrantFence;

use crate::server::state_machine::MemberRecord;

/// One ready holder as a lookup returns it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Located {
    /// The log position the directory view was read at.
    pub revision: Revision,
    pub session: SessionId,
    pub boot: BootId,
    /// The grant that applies to this holder.
    pub fence: GrantFence,
    pub endpoints: Vec<EndpointSpec>,
}

impl Located {
    pub(super) fn of(member: &MemberRecord, revision: Revision) -> Self {
        Self {
            revision,
            session: member.session,
            boot: member.boot,
            fence: member.fence.clone(),
            endpoints: member.endpoints.values().cloned().collect(),
        }
    }
}
