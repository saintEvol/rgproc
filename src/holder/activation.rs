//! Checking the activation proof a resource received against what the directory says.

use crate::client::LookupView;
use crate::holder::activation_proof::ActivationProof;
use crate::holder::activation_refusal::ActivationRefused;
use crate::holder::holder_challenge::HolderChallenge;
use crate::id::Principal;
use crate::server::state_machine::Located;
use crate::server::state_machine::MemberPhase;

/// Check that `proof` shows the holder the directory names for the grant of `challenge`,
/// and that the caller is that holder.
///
/// `view` is what a lookup of the exclusive name answered: a confirmed read, since a
/// lookup that could not confirm its answer is an error and not a view. `challenge` is
/// the one the resource gave the caller on the connection the proof came on, and still
/// holds as outstanding. `caller` is the principal that connection authenticated.
///
/// A proof is refused, and nothing is activated, when it answers another challenge (one
/// sent again, or made for another activation), when the view names nobody or another
/// grant than the challenge was issued for, when it names another session or process
/// start than the proof does (an earlier start of the same deployment), when the
/// authenticated caller is not the principal the view names, when the holder is not
/// ready, when the directory holds no key for the session, or when the proof was not made
/// with that key. The checks need no clock and take the directory at nothing but `view`:
/// read the holder right before the activation, and check the proof against that read.
pub fn verify_activation(
    view: &LookupView<Option<Located>>,
    challenge: &HolderChallenge,
    proof: &ActivationProof,
    caller: &Principal,
) -> Result<(), ActivationRefused> {
    // First that the proof is the answer to what this resource asked, and that the view
    // is of the grant it asked about: what follows compares the proof with the view.
    if proof.challenge != *challenge {
        return Err(ActivationRefused::AnotherChallenge);
    }
    let holder = view.value.as_ref().ok_or(ActivationRefused::StaleView)?;
    if view.cluster != challenge.fence.cluster || holder.fence != challenge.fence {
        return Err(ActivationRefused::StaleView);
    }

    // Then that the proof and the view speak of the same start, and that the one who
    // sent the proof is the subject of that start.
    if holder.session != proof.session || holder.boot != proof.boot {
        return Err(ActivationRefused::AnotherBoot);
    }
    if &holder.principal != caller {
        return Err(ActivationRefused::AnotherPrincipal);
    }
    if holder.phase != MemberPhase::Ready {
        return Err(ActivationRefused::Draining);
    }

    // Last the proof itself, against the key the directory bound the session to.
    let key = holder.holder.ok_or(ActivationRefused::Unbound)?;
    if !key.verifies_activation(proof) {
        return Err(ActivationRefused::InvalidSignature);
    }
    Ok(())
}
