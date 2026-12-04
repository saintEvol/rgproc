//! Transitions that end or narrow a session's hold on every name at once: `Drain`,
//! and the release that `Close` and a reclaim share.

use crate::id::SessionId;
use crate::resource::ResourceName;

use crate::server::state_machine::CommandReply;
use crate::server::state_machine::Effect;
use crate::server::state_machine::MemberPhase;
use crate::server::state_machine::MemberRecord;
use crate::server::state_machine::SessionPhase;
use crate::server::state_machine::SessionState;
use crate::server::state_machine::directory_state::Names;
use crate::server::state_machine::transition::Transition;

/// Withdraw routing for every name of the session. The grants are kept, so work in
/// flight can finish while the session keeps renewing.
pub(super) fn drain(names: &mut Names, session: &mut SessionState) -> Transition {
    session.phase = SessionPhase::Draining;
    let changed = for_each_member(names, session.id, |member| {
        member.phase = MemberPhase::Draining
    });
    Transition::changed(CommandReply::Drained, name_effects(changed))
}

/// Remove the session from every name it holds. A name whose last member leaves is
/// removed with it. Returns the names that changed.
pub(super) fn release(names: &mut Names, session: SessionId) -> Vec<ResourceName> {
    let mut changed = Vec::new();
    names.retain(|name, record| {
        if record.members.remove(&session).is_none() {
            return true;
        }
        changed.push(name.clone());
        !record.members.is_empty()
    });
    changed
}

/// The effects of a session ending: the session itself and every name it released.
pub(super) fn end_effects(session: SessionId, released: Vec<ResourceName>) -> Vec<Effect> {
    std::iter::once(Effect::SessionRemoved { session })
        .chain(name_effects(released))
        .collect()
}

fn name_effects(names: Vec<ResourceName>) -> Vec<Effect> {
    names
        .into_iter()
        .map(|name| Effect::NameChanged { name })
        .collect()
}

/// Apply `change` to every member the session has and return their names.
fn for_each_member(
    names: &mut Names,
    session: SessionId,
    mut change: impl FnMut(&mut MemberRecord),
) -> Vec<ResourceName> {
    let mut changed = Vec::new();
    for record in names.values_mut() {
        if let Some(member) = record.members.get_mut(&session) {
            change(member);
            changed.push(record.name.clone());
        }
    }
    changed
}
