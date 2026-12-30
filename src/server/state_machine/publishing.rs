//! Transitions of the endpoints a held name publishes: `Ready`, `Suspend` and
//! `ReplaceEndpoint`.

use std::collections::BTreeSet;

use crate::endpoint::EndpointSlot;
use crate::endpoint::EndpointSpec;
use crate::id::EndpointId;
use crate::resource::Hold;
use crate::resource::ResourceName;

use crate::server::state_machine::CommandReply;
use crate::server::state_machine::Effect;
use crate::server::state_machine::EndpointPublication;
use crate::server::state_machine::InvalidRequest;
use crate::server::state_machine::MemberPhase;
use crate::server::state_machine::MemberRecord;
use crate::server::state_machine::Publication;
use crate::server::state_machine::Rejection;
use crate::server::state_machine::SessionState;
use crate::server::state_machine::batch_check::batch_fault;
use crate::server::state_machine::directory_state::Names;
use crate::server::state_machine::endpoint_change::EndpointChange;
use crate::server::state_machine::transition::Transition;

/// The most names one `Ready` or one `Suspend` may carry.
pub const MAX_PUBLICATIONS: usize = 64;

/// The most endpoints one member may publish.
pub const MAX_ENDPOINTS_PER_MEMBER: usize = 16;

/// Publish every endpoint of each name and report it ready, as one change.
pub(super) fn ready(
    names: &mut Names,
    session: &SessionState,
    publications: &[Publication],
) -> Transition {
    if let Some(reason) = batch_fault(
        publications
            .iter()
            .map(|publication| &publication.hold.name),
        MAX_PUBLICATIONS,
    ) {
        return Transition::refused(Rejection::InvalidRequest { reason });
    }

    // One invalid publication refuses the whole batch, so every one is checked before
    // any is applied.
    for publication in publications {
        if let Err(rejection) = check_publication(names, session, publication) {
            return Transition::refused(rejection);
        }
    }

    let mut effects = Vec::with_capacity(publications.len());
    for publication in publications {
        let member = member_mut(names, session, &publication.hold.name).expect("checked above");
        member.endpoints = publication
            .endpoints
            .iter()
            .map(|spec| (spec.slot.clone(), spec.clone()))
            .collect();
        member.phase = MemberPhase::Ready;
        effects.push(Effect::NameChanged {
            name: publication.hold.name.clone(),
        });
    }
    Transition::changed(CommandReply::Ready, effects)
}

/// Publish one endpoint and make its names routable in a single batch, preserving
/// the other slots. A previous activation's withdrawal may already have applied.
pub(super) fn publish_endpoint(
    names: &mut Names,
    session: &SessionState,
    publications: &[EndpointPublication],
    endpoint: &EndpointSpec,
) -> Transition {
    if let Some(reason) = batch_fault(
        publications
            .iter()
            .map(|publication| &publication.hold.name),
        MAX_PUBLICATIONS,
    ) {
        return Transition::refused(Rejection::InvalidRequest { reason });
    }
    for publication in publications {
        let hold = &publication.hold;
        let member = match held_member(names, session, hold) {
            Ok(member) => member,
            Err(reason) => return Transition::refused(reason),
        };
        let previous = member
            .endpoints
            .get(&endpoint.slot)
            .map(|spec| spec.endpoint_id);
        if previous.is_some() && previous != publication.previous {
            return Transition::refused(Rejection::StaleTarget {
                name: hold.name.clone(),
                slot: endpoint.slot.clone(),
            });
        }
        if let Err(reason) = check_replacement(
            session,
            &hold.name,
            member,
            &endpoint.slot,
            endpoint,
            previous.as_ref(),
        ) {
            return Transition::refused(Rejection::InvalidRequest { reason });
        }
    }

    let effects = publications
        .iter()
        .map(|publication| {
            let name = &publication.hold.name;
            let member = member_mut(names, session, name).expect("checked above");
            member
                .endpoints
                .insert(endpoint.slot.clone(), endpoint.clone());
            member.phase = MemberPhase::Ready;
            Effect::NameChanged { name: name.clone() }
        })
        .collect();
    Transition::changed(CommandReply::EndpointPublished, effects)
}

/// Withdraw slots that still point to the stopped activation. Leave every newer
/// activation and any other service on the member in place.
pub(super) fn withdraw_endpoint(
    names: &mut Names,
    session: &SessionState,
    holds: &[Hold],
    slot: &EndpointSlot,
    endpoint: EndpointId,
) -> Transition {
    if let Some(reason) = batch_fault(holds.iter().map(|hold| &hold.name), MAX_PUBLICATIONS) {
        return Transition::refused(Rejection::InvalidRequest { reason });
    }
    for hold in holds {
        if let Err(reason) = held_member(names, session, hold) {
            return Transition::refused(reason);
        }
    }

    let mut effects = Vec::new();
    for hold in holds {
        let member = member_mut(names, session, &hold.name).expect("checked above");
        if member
            .endpoints
            .get(slot)
            .is_none_or(|current| current.endpoint_id != endpoint)
        {
            continue;
        }
        member.endpoints.remove(slot);
        if member.phase == MemberPhase::Ready && member.endpoints.is_empty() {
            member.phase = MemberPhase::Starting;
        }
        effects.push(Effect::NameChanged {
            name: hold.name.clone(),
        });
    }
    Transition::changed(CommandReply::EndpointWithdrawn, effects)
}

/// Return held names to `Starting`. Their grants and endpoints are kept.
pub(super) fn suspend(names: &mut Names, session: &SessionState, holds: &[Hold]) -> Transition {
    if let Some(reason) = batch_fault(holds.iter().map(|hold| &hold.name), MAX_PUBLICATIONS) {
        return Transition::refused(Rejection::InvalidRequest { reason });
    }
    for hold in holds {
        if let Err(rejection) = held_member(names, session, hold) {
            return Transition::refused(rejection);
        }
    }

    let mut effects = Vec::with_capacity(holds.len());
    for hold in holds {
        member_mut(names, session, &hold.name)
            .expect("checked above")
            .phase = MemberPhase::Starting;
        effects.push(Effect::NameChanged {
            name: hold.name.clone(),
        });
    }
    Transition::changed(CommandReply::Suspended, effects)
}

/// Add an endpoint to an empty slot, replace the endpoint a slot holds, or withdraw it.
///
/// A replace or withdraw names the endpoint id the slot is expected to hold. When a
/// newer activation already took the slot, the late report of the older one is refused
/// with `StaleTarget` and leaves the new endpoint in place.
pub(super) fn replace_endpoint(
    names: &mut Names,
    session: &SessionState,
    hold: &Hold,
    slot: &EndpointSlot,
    expected: Option<&EndpointId>,
    replacement: Option<&EndpointSpec>,
) -> Transition {
    let change = match plan(names, session, hold, slot, expected, replacement) {
        Ok(change) => change,
        Err(rejection) => return Transition::refused(rejection),
    };

    let Some(member) = member_mut(names, session, &hold.name) else {
        return Transition::refused(Rejection::NotHeld {
            name: hold.name.clone(),
        });
    };
    let endpoint = match &change {
        EndpointChange::Add(spec) | EndpointChange::Replace(spec) => {
            member.endpoints.insert(spec.slot.clone(), spec.clone());
            Some(spec.clone())
        }
        EndpointChange::Withdraw => {
            member.endpoints.remove(slot);
            None
        }
    };
    Transition::changed(
        CommandReply::EndpointChanged {
            slot: slot.clone(),
            endpoint,
        },
        vec![Effect::NameChanged {
            name: hold.name.clone(),
        }],
    )
}

/// Decide what the replacement does, before anything changes.
fn plan(
    names: &Names,
    session: &SessionState,
    hold: &Hold,
    slot: &EndpointSlot,
    expected: Option<&EndpointId>,
    replacement: Option<&EndpointSpec>,
) -> Result<EndpointChange, Rejection> {
    let member = held_member(names, session, hold)?;
    let name = &hold.name;
    let stale = || Rejection::StaleTarget {
        name: name.clone(),
        slot: slot.clone(),
    };
    let current = member.endpoints.get(slot);

    match (expected, replacement) {
        // Adding requires an empty slot.
        (None, Some(spec)) => {
            if current.is_some() {
                return Err(stale());
            }
            check_replacement(session, name, member, slot, spec, None)
                .map_err(|reason| Rejection::InvalidRequest { reason })?;
            Ok(EndpointChange::Add(spec.clone()))
        }
        // Withdrawing or replacing requires the slot to hold exactly the expected endpoint.
        (Some(expected), replacement) => {
            if !current.is_some_and(|current| current.endpoint_id == *expected) {
                return Err(stale());
            }
            match replacement {
                None => Ok(EndpointChange::Withdraw),
                Some(spec) => {
                    check_replacement(session, name, member, slot, spec, Some(expected))
                        .map_err(|reason| Rejection::InvalidRequest { reason })?;
                    Ok(EndpointChange::Replace(spec.clone()))
                }
            }
        }
        // Neither adding nor removing anything.
        (None, None) => Err(Rejection::InvalidRequest {
            reason: InvalidRequest::EmptySlotOperation {
                name: name.clone(),
                slot: slot.clone(),
            },
        }),
    }
}

fn check_replacement(
    session: &SessionState,
    name: &ResourceName,
    member: &MemberRecord,
    slot: &EndpointSlot,
    spec: &EndpointSpec,
    replaces: Option<&EndpointId>,
) -> Result<(), InvalidRequest> {
    if spec.slot != *slot {
        return Err(InvalidRequest::SlotMismatch {
            name: name.clone(),
            slot: slot.clone(),
        });
    }
    if let Some(reason) = spec_fault(session, name, spec) {
        return Err(reason);
    }
    // A replacement is a new activation: it must not answer to the id of the old one.
    if Some(&spec.endpoint_id) == replaces {
        return Err(InvalidRequest::ReplacementReusesEndpointId {
            name: name.clone(),
            slot: slot.clone(),
        });
    }
    if replaces.is_none() && member.endpoints.len() >= MAX_ENDPOINTS_PER_MEMBER {
        return Err(InvalidRequest::EndpointLimit { name: name.clone() });
    }
    if member
        .endpoints
        .values()
        .any(|current| current.endpoint_id == spec.endpoint_id)
    {
        return Err(InvalidRequest::DuplicateEndpointId {
            name: name.clone(),
            endpoint: spec.endpoint_id,
        });
    }
    Ok(())
}

/// Check one publication against the member it is published for.
fn check_publication(
    names: &Names,
    session: &SessionState,
    publication: &Publication,
) -> Result<(), Rejection> {
    held_member(names, session, &publication.hold)?;
    let name = &publication.hold.name;

    if publication.endpoints.len() > MAX_ENDPOINTS_PER_MEMBER {
        return Err(Rejection::InvalidRequest {
            reason: InvalidRequest::EndpointLimit { name: name.clone() },
        });
    }

    let mut slots = BTreeSet::new();
    let mut ids = BTreeSet::new();
    for spec in &publication.endpoints {
        let reason = if !slots.insert(&spec.slot) {
            InvalidRequest::DuplicateSlot {
                name: name.clone(),
                slot: spec.slot.clone(),
            }
        } else if !ids.insert(spec.endpoint_id) {
            InvalidRequest::DuplicateEndpointId {
                name: name.clone(),
                endpoint: spec.endpoint_id,
            }
        } else {
            match spec_fault(session, name, spec) {
                Some(reason) => reason,
                None => continue,
            }
        };
        return Err(Rejection::InvalidRequest { reason });
    }
    Ok(())
}

/// The format fault of one endpoint, if it has one.
fn spec_fault(
    session: &SessionState,
    name: &ResourceName,
    spec: &EndpointSpec,
) -> Option<InvalidRequest> {
    if spec.target.boot != session.boot {
        return Some(InvalidRequest::TargetBootMismatch { name: name.clone() });
    }
    if spec.endpoint_id != spec.target.endpoint {
        return Some(InvalidRequest::EndpointIdMismatch { name: name.clone() });
    }
    None
}

/// The member record of the session for the held name, if the grant it presents is the
/// current one.
pub(super) fn held_member<'a>(
    names: &'a Names,
    session: &SessionState,
    hold: &Hold,
) -> Result<&'a MemberRecord, Rejection> {
    let Some(member) = names
        .get(&hold.name)
        .and_then(|record| record.members.get(&session.id))
    else {
        return Err(Rejection::NotHeld {
            name: hold.name.clone(),
        });
    };
    if member.fence != hold.fence {
        return Err(Rejection::StaleFence {
            name: hold.name.clone(),
            presented: hold.fence.clone(),
            current: member.fence.clone(),
        });
    }
    Ok(member)
}

fn member_mut<'a>(
    names: &'a mut Names,
    session: &SessionState,
    name: &ResourceName,
) -> Option<&'a mut MemberRecord> {
    names
        .get_mut(name)
        .and_then(|record| record.members.get_mut(&session.id))
}
