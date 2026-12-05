//! The `SetClaimPermissions` transition: the grants of one principal are replaced whole.

use std::collections::BTreeSet;

use crate::id::Principal;
use crate::id::Revision;
use crate::resource::Claim;

use crate::server::state_machine::ClaimPermissions;
use crate::server::state_machine::CommandReply;
use crate::server::state_machine::Effect;
use crate::server::state_machine::InvalidRequest;
use crate::server::state_machine::Rejection;
use crate::server::state_machine::transition::Transition;

/// Make `grants` the exact names `principal` may claim.
///
/// The change is made only if the permissions are still at `expected`, the position the
/// caller read them at: a change that arrives late does not overwrite a newer one. A
/// request sent again after its reply was lost, or one that asks for what the permissions
/// already say, changes nothing and is answered with the permissions as they are.
pub(super) fn set(
    permissions: &mut ClaimPermissions,
    principal: &Principal,
    expected: Option<Revision>,
    grants: &[Claim],
    position: Revision,
) -> Transition {
    // A name is held in one mode, which its first claim fixes: a list that names it
    // twice, in one mode or in two, cannot say which it grants.
    let mut names = BTreeSet::new();
    if let Some(twice) = grants.iter().find(|grant| !names.insert(&grant.name)) {
        return Transition::refused(Rejection::InvalidRequest {
            reason: InvalidRequest::DuplicateName {
                name: twice.name.clone(),
            },
        });
    }

    let wanted: BTreeSet<Claim> = grants.iter().cloned().collect();
    if permissions.grants.get(principal) == Some(&wanted) {
        return Transition::unchanged(CommandReply::PermissionsSet {
            revision: permissions.revision,
        });
    }
    if permissions.revision != expected {
        return Transition::refused(Rejection::StalePermissions {
            current: permissions.revision,
        });
    }

    permissions.grants.insert(principal.clone(), wanted);
    permissions.revision = Some(position);
    Transition::changed(
        CommandReply::PermissionsSet {
            revision: Some(position),
        },
        vec![Effect::PermissionsChanged],
    )
}
