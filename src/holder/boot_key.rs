use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;
use std::sync::LazyLock;
use std::sync::Mutex;
use std::sync::PoisonError;

use ed25519_dalek::Signer;
use ed25519_dalek::SigningKey;
use uuid::Uuid;

use crate::holder::activation_proof::ActivationProof;
use crate::holder::holder_challenge::HolderChallenge;
use crate::holder::holder_key::HolderKey;
use crate::holder::holder_proof::HolderProof;
use crate::holder::signing;
use crate::id::BootId;
use crate::id::ClusterId;
use crate::id::CommandSeq;
use crate::id::RenewRound;
use crate::id::SessionId;
use crate::server::state_machine::SessionCommand;

/// The key this process keeps for each of its starts.
static STARTS: LazyLock<Mutex<HashMap<(ClusterId, BootId), BootKey>>> =
    LazyLock::new(Mutex::default);

/// The signing key of one process start, and the only place its private half exists.
///
/// The directory never sees it: it keeps the public half
/// ([`BootKey::public`]) bound to the session, and verifies what this key signs.
#[derive(Clone)]
pub struct BootKey(Arc<SigningKey>);

impl BootKey {
    /// Mint the key of a new process start.
    pub fn generate() -> Self {
        let mut seed = [0u8; 32];
        // Two independent random ids are the 32 bytes: the crate draws randomness from
        // no other source.
        seed[..16].copy_from_slice(&Uuid::new_v4().into_bytes());
        seed[16..].copy_from_slice(&Uuid::new_v4().into_bytes());
        Self::from_seed(seed)
    }

    /// The key whose seed is `seed`. The same seed gives the same key, as a test or a
    /// replay needs.
    pub fn from_seed(seed: [u8; 32]) -> Self {
        Self(Arc::new(SigningKey::from_bytes(&seed)))
    }

    /// The key of the start `boot` of `cluster` in this process: minted by the first
    /// call, and the same at every later one.
    ///
    /// A registration reserves it before its `Open` is first sent. A call made again
    /// under the same start, as one does whose answer was lost, presents the same key, so
    /// the directory answers with the session it already opened instead of refusing
    /// another key for it.
    pub(crate) fn for_start(cluster: ClusterId, boot: BootId) -> Self {
        let mut starts = STARTS.lock().unwrap_or_else(PoisonError::into_inner);
        starts
            .entry((cluster, boot))
            .or_insert_with(Self::generate)
            .clone()
    }

    /// The public half, which the directory binds the session to.
    pub fn public(&self) -> HolderKey {
        HolderKey::unchecked(self.0.verifying_key().to_bytes())
    }

    /// The proof of the session `session` for its command `(seq, body)`.
    pub fn sign_command(
        &self,
        session: SessionId,
        seq: CommandSeq,
        body: &SessionCommand,
    ) -> HolderProof {
        self.sign(
            signing::COMMAND,
            &signing::CommandBound { session, seq, body },
        )
    }

    /// The proof of the session `session` for its renew `round`.
    pub fn sign_renew(&self, session: SessionId, round: RenewRound) -> HolderProof {
        self.sign(signing::RENEW, &signing::RenewBound { session, round })
    }

    /// The proof that the start `boot`, whose session is `session`, holds the grant of
    /// `challenge`: the answer the resource that gave the challenge out checks.
    pub fn prove_activation(
        &self,
        challenge: &HolderChallenge,
        session: SessionId,
        boot: BootId,
    ) -> ActivationProof {
        let proof = self.sign(
            signing::ACTIVATION,
            &signing::ActivationBound {
                challenge,
                session,
                boot,
            },
        );
        ActivationProof {
            challenge: challenge.clone(),
            session,
            boot,
            proof,
        }
    }

    fn sign(&self, purpose: &str, payload: &impl serde::Serialize) -> HolderProof {
        HolderProof::from_bytes(self.0.sign(&signing::input(purpose, payload)).to_bytes())
    }
}

impl fmt::Debug for BootKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // The private half is shown to nobody.
        f.debug_struct("BootKey")
            .field("public", &self.public())
            .finish()
    }
}
