use std::collections::BTreeMap;
use std::collections::BTreeSet;

use serde::Deserialize;
use serde::Serialize;

use crate::id::Principal;
use crate::id::Revision;
use crate::resource::Claim;

/// Which names a principal may claim, beyond what its capabilities allow.
///
/// A principal the permissions do not name is held to its capabilities alone, as it was
/// before any permissions were given: deployments that share a directory each name their
/// own principals, and none of them widens or narrows what the principals of another may
/// claim. A principal they name may claim exactly the names granted to it. Any other
/// claim refuses the whole `AcquireAll`, and no name is taken.
///
/// The permissions say nothing of names a session already holds. Before the grants of a
/// principal that holds names change, the deployment drains it or releases its names.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClaimPermissions {
    /// The log position of the entry that last changed the permissions, of any principal.
    pub(super) revision: Option<Revision>,
    /// The grants of each principal the permissions name.
    pub(super) grants: BTreeMap<Principal, BTreeSet<Claim>>,
}

impl ClaimPermissions {
    /// The log position of the entry that last changed the permissions, if one did.
    pub fn revision(&self) -> Option<Revision> {
        self.revision
    }

    /// The exact names `principal` may claim. `None` when the permissions do not name
    /// the principal; empty when they name it and grant it nothing.
    pub fn grants(&self, principal: &Principal) -> Option<&BTreeSet<Claim>> {
        self.grants.get(principal)
    }
}
