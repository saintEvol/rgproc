use crate::id::Revision;
use crate::resource::Claim;

/// The exact names a principal may claim, as the cluster keeps them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PrincipalPermissions {
    /// The log position of the entry that last changed the permissions, if one did.
    pub revision: Option<Revision>,
    /// `None` when the permissions do not name the principal: it is held to its
    /// capabilities alone. Empty when they name it, and grant it nothing.
    pub grants: Option<Vec<Claim>>,
}
