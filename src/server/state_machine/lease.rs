//! Lease transitions of a session: `Renew` and the condition an `ExpireIf` checks.

use std::collections::BTreeMap;

use crate::holder::HolderProof;
use crate::id::Principal;
use crate::id::RenewRound;
use crate::id::Revision;
use crate::id::SessionId;

use crate::server::state_machine::CommandReply;
use crate::server::state_machine::Effect;
use crate::server::state_machine::Rejection;
use crate::server::state_machine::SessionState;
use crate::server::state_machine::transition::Transition;

type Sessions = BTreeMap<SessionId, SessionState>;

/// Extend the lease of the session by the round `round`.
///
/// A round that was already applied since the last `Open` of the session is answered
/// with the revision of the renew in effect, and does not extend the lease: a duplicate
/// renew cannot keep a session alive.
pub(super) fn renew(
    sessions: &mut Sessions,
    session: SessionId,
    principal: &Principal,
    round: RenewRound,
    proof: Option<&HolderProof>,
    position: Revision,
) -> Transition {
    let Some(state) = sessions.get_mut(&session) else {
        return Transition::refused(Rejection::AlreadyClosed);
    };
    if &state.principal != principal {
        return Transition::refused(Rejection::NotSessionOwner);
    }
    // As for a command: a session that is bound to a key renews only with a proof of it.
    if !state.renew_proven(proof, round) {
        return Transition::refused(Rejection::ProofInvalid);
    }
    if round.get() <= state.renew_round.get() {
        return Transition::unchanged(CommandReply::Renewed {
            revision: state.renew_revision,
        });
    }

    state.renew_round = round;
    state.renew_revision = position;
    Transition::changed(
        CommandReply::Renewed { revision: position },
        vec![
            Effect::SessionChanged { session },
            Effect::LeaseObserved {
                session,
                revision: position,
            },
        ],
    )
}
