use std::collections::BTreeMap;

use serde::Deserialize;
use serde::Serialize;

use crate::endpoint::EndpointSlot;
use crate::endpoint::EndpointSpec;
use crate::id::BootId;
use crate::id::Revision;
use crate::id::SessionId;
use crate::resource::GrantFence;

use crate::server::state_machine::Located;
use crate::server::state_machine::MemberPhase;

/// One session's hold on one name.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemberRecord {
    pub(super) session: SessionId,
    pub(super) boot: BootId,
    pub(super) phase: MemberPhase,
    pub(super) fence: GrantFence,
    /// The published endpoints, at most one per slot. Each spec's slot is its key.
    pub(super) endpoints: BTreeMap<EndpointSlot, EndpointSpec>,
}

impl MemberRecord {
    /// A freshly granted hold, not routable yet.
    pub(super) fn granted(session: SessionId, boot: BootId, fence: GrantFence) -> Self {
        Self {
            session,
            boot,
            phase: MemberPhase::Starting,
            fence,
            endpoints: BTreeMap::new(),
        }
    }

    /// Whether `whereis` and `members` return this member.
    pub(super) fn is_routable(&self) -> bool {
        self.phase == MemberPhase::Ready
    }

    pub(super) fn locate(&self, revision: Revision) -> Located {
        Located::of(self, revision)
    }
}
