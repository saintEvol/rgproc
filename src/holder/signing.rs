//! What a holder proof is made over: the purpose it is for, and the content of that
//! purpose as one JSON document.

use serde::Serialize;

use crate::holder::holder_challenge::HolderChallenge;
use crate::holder::holder_proof::HolderProof;
use crate::id::BootId;
use crate::id::CommandSeq;
use crate::id::RenewRound;
use crate::id::SessionId;
use crate::server::state_machine::SessionCommand;

/// The purpose of a proof for a sequenced command of a session.
pub(super) const COMMAND: &str = "session command";
/// The purpose of a proof for a renew of a session.
pub(super) const RENEW: &str = "session renew";
/// The purpose of a proof for the activation of a grant.
pub(super) const ACTIVATION: &str = "activation";

/// A sequenced command of a session, as the proof of the command is made over.
#[derive(Serialize)]
pub(super) struct CommandBound<'a> {
    pub(super) session: SessionId,
    pub(super) seq: CommandSeq,
    pub(super) body: &'a SessionCommand,
}

/// A renew round of a session, as the proof of the renew is made over.
#[derive(Serialize)]
pub(super) struct RenewBound {
    pub(super) session: SessionId,
    pub(super) round: RenewRound,
}

/// The activation of a grant, as the proof of the activation is made over. The fence
/// carries the cluster, the name and the grant the activation is for.
#[derive(Serialize)]
pub(super) struct ActivationBound<'a> {
    pub(super) challenge: &'a HolderChallenge,
    pub(super) session: SessionId,
    pub(super) boot: BootId,
}

/// The bytes a proof of `purpose` over `payload` is made over.
///
/// The domain and the length of the purpose keep a proof of one purpose from reading as
/// a proof of another, whatever the payloads are.
pub(super) fn input(purpose: &str, payload: &impl Serialize) -> Vec<u8> {
    // A payload holds strings, numbers, durations and maps with string keys, all of
    // which JSON always encodes: no key or float can make the encoding fail.
    let payload = serde_json::to_vec(payload).expect("a holder proof payload always encodes");
    let mut input = b"rgproc holder proof v1\0".to_vec();
    input.extend_from_slice(&(purpose.len() as u64).to_be_bytes());
    input.extend_from_slice(purpose.as_bytes());
    input.extend_from_slice(&payload);
    input
}

/// Whether `key` made `proof` over `input`.
pub(super) fn proves(key: &[u8; 32], input: &[u8], proof: &HolderProof) -> bool {
    let Ok(key) = ed25519_dalek::VerifyingKey::from_bytes(key) else {
        return false;
    };
    let signature = ed25519_dalek::Signature::from_bytes(proof.as_bytes());
    // Strict: a proof made with a key of small order verifies for nothing.
    key.verify_strict(input, &signature).is_ok()
}
