use serde::Deserialize;
use serde::Serialize;

use crate::holder::holder_challenge::HolderChallenge;
use crate::holder::holder_proof::HolderProof;
use crate::id::BootId;
use crate::id::SessionId;

/// The answer of a holder to a [`HolderChallenge`], sent back over the connection the
/// challenge came on.
///
/// A resource checks it against a confirmed view of the holder with
/// [`verify_activation`](crate::holder::verify_activation), never by itself.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ActivationProof {
    /// The challenge answered.
    pub challenge: HolderChallenge,
    /// The session and the process start that hold the grant.
    pub session: SessionId,
    pub boot: BootId,
    /// Made with the private key of the start, over the challenge, the session and the
    /// start.
    pub proof: HolderProof,
}
