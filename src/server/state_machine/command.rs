use std::fmt;

use serde::Deserialize;
use serde::Serialize;

use crate::holder::HolderKey;
use crate::holder::HolderProof;
use crate::id::BootId;
use crate::id::ClusterId;
use crate::id::CommandSeq;
use crate::id::Principal;
use crate::id::RenewRound;
use crate::id::Revision;
use crate::id::SessionId;
use crate::resource::Claim;

use crate::server::state_machine::LeasePolicy;
use crate::server::state_machine::SessionCommand;

/// One entry of the directory log.
///
/// Every replica applies the same bytes in the same order and derives the same reply.
/// Random ids exist before submission, and no clock reading or outside action happens
/// while a command is applied.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
// One of these is made per request and carried by value. Boxing its largest payload
// would cost every caller an allocation for the sake of the few largest ones.
#[allow(clippy::large_enum_variant)]
pub enum Command {
    /// Open a session for a principal and a process start. Repeating it for the same
    /// principal and the same active start returns the session already open, observes
    /// it anew as a renew does, and starts the rounds of its renews again.
    Open {
        principal: Principal,
        boot: BootId,
        /// The public key the session is bound to. `None` only in an entry written
        /// before sessions were bound: it opens a session unbound, as it did then.
        #[serde(default)]
        holder: Option<HolderKey>,
    },

    /// A sequenced command of one session, sent by `principal`. The session has to be
    /// bound to that principal. Resending the same `(session, seq)` with the same
    /// content replays the stored reply.
    Session {
        session: SessionId,
        principal: Principal,
        seq: CommandSeq,
        body: SessionCommand,
        /// The proof of the holder for this command. A session that is bound to a key
        /// takes the command only with a proof that key made.
        #[serde(default)]
        proof: Option<HolderProof>,
    },

    /// Extend the lease of a session, sent by the principal it is bound to. A round that
    /// was already applied since the last `Open` of the session is answered as the
    /// renew in effect was, and extends nothing.
    Renew {
        session: SessionId,
        principal: Principal,
        round: RenewRound,
        /// The proof of the holder for this renew, as for a command.
        #[serde(default)]
        proof: Option<HolderProof>,
    },

    /// Reclaim a session if its last lease revision is still `expected_renew_revision`.
    ExpireIf {
        session: SessionId,
        expected_renew_revision: Revision,
    },

    /// Fix the identity and the lease policy of the cluster, once.
    ConfigureCluster {
        cluster: ClusterId,
        lease: LeasePolicy,
    },

    /// Make `grants` the exact names `principal` may claim, while the permissions are
    /// still at `expected`. A claim of anything else refuses the whole `AcquireAll`, and
    /// no name is taken.
    SetClaimPermissions {
        principal: Principal,
        /// The log position the caller read the permissions at, or `None` when it read
        /// none. Another position refuses the change.
        expected: Option<Revision>,
        grants: Vec<Claim>,
    },
}

impl fmt::Display for Command {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Open {
                principal, boot, ..
            } => write!(f, "Open({principal}, {boot})"),
            Self::Session {
                session, seq, body, ..
            } => {
                write!(f, "Session({session}, {seq}, {body})")
            }
            Self::Renew { session, round, .. } => write!(f, "Renew({session}, {round})"),
            Self::ExpireIf {
                session,
                expected_renew_revision,
            } => write!(f, "ExpireIf({session}, at {expected_renew_revision})"),
            Self::ConfigureCluster { cluster, lease } => {
                write!(f, "ConfigureCluster({cluster}, {lease})")
            }
            Self::SetClaimPermissions {
                principal, grants, ..
            } => write!(
                f,
                "SetClaimPermissions({principal}, {} grants)",
                grants.len()
            ),
        }
    }
}
