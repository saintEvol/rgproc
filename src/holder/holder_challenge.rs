use serde::Deserialize;
use serde::Serialize;

use crate::holder::challenge::Challenge;
use crate::id::Principal;
use crate::resource::GrantFence;

/// What a resource asks the holder of a grant to prove itself with, sent to the holder
/// over the authenticated connection.
///
/// The proof made for it is of no use to any other resource, for any other grant or for
/// any other activation: every field of the challenge is in what the proof is made over.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HolderChallenge {
    /// The value minted for this activation alone.
    pub id: Challenge,
    /// The principal of the resource that gives the challenge out.
    pub receiver: Principal,
    /// The grant the confirmed view of the holder named when the challenge was minted.
    /// It carries the cluster, the name and the grant itself.
    pub fence: GrantFence,
}

impl HolderChallenge {
    /// Mint a challenge for the activation of the grant `holder` was read with, given
    /// out by `receiver`.
    pub fn mint(receiver: Principal, fence: GrantFence) -> Self {
        Self {
            id: Challenge::mint(),
            receiver,
            fence,
        }
    }
}
