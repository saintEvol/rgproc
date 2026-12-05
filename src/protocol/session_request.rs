use serde::Deserialize;
use serde::Serialize;

use crate::holder::HolderProof;
use crate::id::ClusterId;
use crate::id::CommandSeq;
use crate::id::RenewRound;
use crate::id::SessionId;
use crate::server::state_machine::SessionCommand;

/// One request on an open session.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
// One of these is made per request and carried by value. Boxing its largest payload
// would cost every caller an allocation for the sake of the few largest ones.
#[allow(clippy::large_enum_variant)]
pub enum SessionRequest {
    /// A sequenced command. Its identity is `(session, seq)`.
    Command {
        cluster: ClusterId,
        session: SessionId,
        seq: CommandSeq,
        body: SessionCommand,
        /// The proof of the holder for this command. A session bound to a key takes the
        /// command without it, or with one another key made, as `ProofInvalid`.
        #[serde(default)]
        proof: Option<HolderProof>,
    },

    /// Extend the lease by the round `round`.
    Renew {
        cluster: ClusterId,
        session: SessionId,
        round: RenewRound,
        /// The proof of the holder for this renew, as for a command.
        #[serde(default)]
        proof: Option<HolderProof>,
    },
}

impl SessionRequest {
    /// The cluster the caller fixed.
    pub fn cluster(&self) -> ClusterId {
        match self {
            Self::Command { cluster, .. } | Self::Renew { cluster, .. } => *cluster,
        }
    }
}
