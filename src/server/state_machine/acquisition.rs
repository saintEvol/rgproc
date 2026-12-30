//! Atomic initial acquisition and independent changes to a live session.

use crate::id::ClusterId;
use crate::id::Revision;
use crate::resource::Claim;
use crate::resource::GrantFence;
use crate::resource::Hold;
use crate::resource::NameMode;

use crate::server::state_machine::ClaimPermissions;
use crate::server::state_machine::CommandReply;
use crate::server::state_machine::Effect;
use crate::server::state_machine::MemberRecord;
use crate::server::state_machine::NameRecord;
use crate::server::state_machine::Rejection;
use crate::server::state_machine::SessionState;
use crate::server::state_machine::batch_check::batch_fault;
use crate::server::state_machine::directory_state::Names;
use crate::server::state_machine::transition::Transition;

/// Maximum simultaneous names per session, including group memberships.
pub const MAX_CLAIMS: usize = 64;

/// AcquireAll confirms the exact initial set. ClaimOne changes only its named member.
///
/// A principal the permissions name may claim exactly the names they grant it. One name
/// that is not granted refuses the batch whole, and leaves every name of the batch
/// untouched.
pub(super) fn acquire(
    names: &mut Names,
    permissions: &ClaimPermissions,
    session: &SessionState,
    cluster: ClusterId,
    position: Revision,
    claims: &[Claim],
    incremental: bool,
) -> Transition {
    if let Some(reason) = batch_fault(claims.iter().map(|claim| &claim.name), MAX_CLAIMS) {
        return Transition::refused(Rejection::InvalidRequest { reason });
    }

    // An existing name keeps the mode of its first successful claim.
    for claim in claims {
        if let Some(record) = names.get(&claim.name)
            && record.mode != claim.mode
        {
            return Transition::refused(Rejection::NameModeConflict {
                name: claim.name.clone(),
                existing: record.mode,
                requested: claim.mode,
            });
        }
    }

    let held = held_grants(names, session);
    if incremental {
        // The caller supplies std::slice::from_ref for ClaimOne. A repeated
        // claim must preserve the original generation and its Ready endpoints.
        if let Some(grants) = &held {
            if let Some(hold) = grants.iter().find(|h| h.name == claims[0].name) {
                return Transition::unchanged(CommandReply::Claimed { hold: hold.clone() });
            }
            if grants.len() >= MAX_CLAIMS {
                return Transition::refused(Rejection::InvalidRequest {
                    reason: super::InvalidRequest::BatchTooLarge,
                });
            }
        }
    } else if let Some(held) = held {
        return if same_set(&held, claims) {
            Transition::unchanged(CommandReply::Granted { grants: held })
        } else {
            Transition::refused(Rejection::ClaimSetFixed)
        };
    }

    // The permissions name the principal: each name it asks for has to be granted to
    // it, in the mode it asks for. Asked after the names a session holds already, which
    // it confirms as it did before the permissions changed, and before anything is
    // said of who holds a name.
    if let Some(allowed) = permissions.grants.get(&session.principal)
        && let Some(claim) = claims.iter().find(|claim| !allowed.contains(claim))
    {
        return Transition::refused(Rejection::ClaimNotPermitted {
            name: claim.name.clone(),
            mode: claim.mode,
        });
    }

    // An exclusive name admits one holder at a time.
    for claim in claims {
        if claim.mode != NameMode::Exclusive {
            continue;
        }
        if let Some(holder) = names
            .get(&claim.name)
            .and_then(|record| record.members.keys().next())
        {
            return Transition::refused(Rejection::NameInUse {
                name: claim.name.clone(),
                holder: *holder,
            });
        }
    }

    // Every check passed: grant the whole set under fences that share the log position.
    let mut grants = Vec::with_capacity(claims.len());
    let mut effects = Vec::with_capacity(claims.len());
    for claim in claims {
        let record = names
            .entry(claim.name.clone())
            .or_insert_with(|| NameRecord::new(claim.name.clone(), claim.mode));
        let fence = GrantFence::new(cluster, claim.name.clone(), position.get());
        record.members.insert(
            session.id,
            MemberRecord::granted(session.id, session.boot, fence.clone()),
        );
        grants.push(Hold::new(claim.name.clone(), fence));
        effects.push(Effect::NameChanged {
            name: claim.name.clone(),
        });
    }
    let reply = if incremental {
        CommandReply::Claimed {
            hold: grants.remove(0),
        }
    } else {
        CommandReply::Granted { grants }
    };
    Transition::changed(reply, effects)
}

/// The names the session holds, or `None` when it holds none.
fn held_grants(names: &Names, session: &SessionState) -> Option<Vec<Hold>> {
    let grants: Vec<Hold> = names
        .values()
        .filter_map(|record| {
            record
                .members
                .get(&session.id)
                .map(|member| Hold::new(record.name.clone(), member.fence.clone()))
        })
        .collect();
    (!grants.is_empty()).then_some(grants)
}

fn same_set(held: &[Hold], claims: &[Claim]) -> bool {
    held.len() == claims.len()
        && claims
            .iter()
            .all(|claim| held.iter().any(|hold| hold.name == claim.name))
}

/// A delayed release cannot remove a later grant, even in the same session.
pub(super) fn release_one(names: &mut Names, session: &SessionState, hold: &Hold) -> Transition {
    if let Err(reason) = super::publishing::held_member(names, session, hold) {
        return Transition::refused(reason);
    }
    if let Some(record) = names.get_mut(&hold.name) {
        record.members.remove(&session.id);
        if record.members.is_empty() {
            names.remove(&hold.name);
        }
    }
    Transition::changed(
        CommandReply::Released,
        vec![Effect::NameChanged {
            name: hold.name.clone(),
        }],
    )
}
