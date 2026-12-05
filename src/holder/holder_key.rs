use std::fmt;

use serde::Deserialize;
use serde::Deserializer;
use serde::Serialize;
use serde::Serializer;

use super::hex::hex;
use super::hex::unhex;
use crate::holder::activation_proof::ActivationProof;
use crate::holder::holder_proof::HolderProof;
use crate::holder::signing;
use crate::id::CommandSeq;
use crate::id::RenewRound;
use crate::id::SessionId;
use crate::server::state_machine::SessionCommand;

/// The public key a session is bound to: the verifying key of the signing key that the
/// process start keeps to itself.
///
/// The directory keeps it with the session and returns it with every holder it names.
/// It is 32 bytes of an Ed25519 verifying key, in lowercase hex on the wire.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct HolderKey([u8; 32]);

/// Why 32 bytes are no key a session can be bound to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InvalidHolderKey;

impl fmt::Display for InvalidHolderKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("the bytes are no Ed25519 verifying key")
    }
}

impl std::error::Error for InvalidHolderKey {}

impl HolderKey {
    /// The key that is `bytes`. [`Err`] when they are no Ed25519 verifying key.
    pub fn new(bytes: [u8; 32]) -> Result<Self, InvalidHolderKey> {
        ed25519_dalek::VerifyingKey::from_bytes(&bytes)
            .map(|_| Self::unchecked(bytes))
            .map_err(|_| InvalidHolderKey)
    }

    /// The key of `bytes`, which are known to be a verifying key.
    pub(super) const fn unchecked(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }

    pub const fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }

    /// Whether `proof` was made by the holder of this key for the command `(session, seq,
    /// body)`.
    pub fn verifies_command(
        &self,
        proof: &HolderProof,
        session: SessionId,
        seq: CommandSeq,
        body: &SessionCommand,
    ) -> bool {
        self.proves(
            signing::COMMAND,
            &signing::CommandBound { session, seq, body },
            proof,
        )
    }

    /// Whether `proof` was made by the holder of this key for the renew `round` of
    /// `session`.
    pub fn verifies_renew(
        &self,
        proof: &HolderProof,
        session: SessionId,
        round: RenewRound,
    ) -> bool {
        self.proves(
            signing::RENEW,
            &signing::RenewBound { session, round },
            proof,
        )
    }

    /// Whether `proof` was made by the holder of this key, for the activation it names.
    pub fn verifies_activation(&self, proof: &ActivationProof) -> bool {
        self.proves(
            signing::ACTIVATION,
            &signing::ActivationBound {
                challenge: &proof.challenge,
                session: proof.session,
                boot: proof.boot,
            },
            &proof.proof,
        )
    }

    fn proves(&self, purpose: &str, payload: &impl Serialize, proof: &HolderProof) -> bool {
        signing::proves(&self.0, &signing::input(purpose, payload), proof)
    }
}

impl fmt::Display for HolderKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&hex(&self.0))
    }
}

impl Serialize for HolderKey {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&hex(&self.0))
    }
}

impl<'de> Deserialize<'de> for HolderKey {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let text = String::deserialize(deserializer)?;
        // A key that is no verifying key is refused here: it never reaches the state.
        Self::new(
            unhex(&text)
                .ok_or_else(|| serde::de::Error::custom("a holder key is 64 hex digits"))?,
        )
        .map_err(serde::de::Error::custom)
    }
}
