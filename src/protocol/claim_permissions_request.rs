use serde::Deserialize;
use serde::Serialize;

use crate::id::ClusterId;
use crate::id::Principal;
use crate::id::Revision;
use crate::resource::Claim;

/// Read the permissions of one principal, or replace them.
///
/// Both need the `admin` capability: the permissions are the deployment's word on what
/// its principals may claim, and no principal gives it about its own.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ClaimPermissionsRequest {
    /// The exact names `principal` may claim, as the cluster keeps them.
    Read {
        cluster: ClusterId,
        principal: Principal,
    },

    /// Make `grants` the exact names `principal` may claim, as one entry of the log.
    ///
    /// The change is made only while the permissions are at `expected_revision`, the
    /// position a read or an earlier replacement answered: one that is refused as stale
    /// changed nothing, and is made again from a new read. `None` is the position before
    /// any change was made. A request sent again is answered with the permissions as they
    /// are.
    Replace {
        cluster: ClusterId,
        principal: Principal,
        expected_revision: Option<Revision>,
        grants: Vec<Claim>,
    },
}

impl ClaimPermissionsRequest {
    /// The cluster the caller fixed.
    pub fn cluster(&self) -> ClusterId {
        match self {
            Self::Read { cluster, .. } | Self::Replace { cluster, .. } => *cluster,
        }
    }

    /// The principal the request is about.
    pub fn principal(&self) -> &Principal {
        match self {
            Self::Read { principal, .. } | Self::Replace { principal, .. } => principal,
        }
    }
}
