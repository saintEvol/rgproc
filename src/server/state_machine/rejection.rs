use serde::Deserialize;
use serde::Serialize;

use crate::endpoint::EndpointSlot;
use crate::id::ClusterId;
use crate::id::CommandSeq;
use crate::id::Revision;
use crate::id::SessionId;
use crate::resource::GrantFence;
use crate::resource::NameMode;
use crate::resource::ResourceName;

use crate::server::state_machine::InvalidRequest;

/// A determinate refusal of a command. The outcome is final for that command: the
/// directory committed it, and every replica records the same refusal.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Rejection {
    /// The cluster has no identity and lease policy yet.
    NotConfigured,

    /// The cluster is already configured with another identity or lease policy. Neither
    /// changes under the same history.
    ClusterAlreadyConfigured { cluster: ClusterId },

    /// No session with this id is active: it was closed or reclaimed.
    AlreadyClosed,

    /// The session is draining and takes no command that adds routing.
    Draining,

    /// The command names a session that is bound to another principal. Session ids are
    /// derived from log positions and therefore known to everyone; the principal is what
    /// keeps a session to the subject that opened it.
    NotSessionOwner,

    /// An exclusive name already has a holder.
    NameInUse {
        name: ResourceName,
        holder: SessionId,
    },

    /// The name exists with another mode.
    NameModeConflict {
        name: ResourceName,
        existing: NameMode,
        requested: NameMode,
    },

    /// The session does not hold the name.
    NotHeld { name: ResourceName },

    /// The grant presented is not the one this session holds for the name.
    StaleFence {
        name: ResourceName,
        presented: GrantFence,
        current: GrantFence,
    },

    /// The slot does not hold the expected endpoint, for example because a newer
    /// activation already replaced it.
    StaleTarget {
        name: ResourceName,
        slot: EndpointSlot,
    },

    /// AcquireAll must confirm the current set. Use ClaimOne or ReleaseOne to
    /// change membership in a live session.
    ClaimSetFixed,

    /// The current sequence number came again with another content.
    SequenceReused { seq: CommandSeq },

    /// A sequence number below the one the session already applied.
    StaleSequence { seq: CommandSeq },

    /// A sequence number above the next one the session expects.
    SequenceGap {
        seq: CommandSeq,
        expected: CommandSeq,
    },

    /// The command violates the format of its own kind.
    InvalidRequest { reason: InvalidRequest },

    /// An initial or incremental claim names a resource or mode that the permissions
    /// do not grant the principal. The whole batch is refused and no name is taken.
    ClaimNotPermitted { name: ResourceName, mode: NameMode },

    /// The permissions changed since the caller read them. Nothing was made; this is the
    /// position they are at.
    StalePermissions { current: Option<Revision> },

    /// Another key was offered for a session that is bound to one already. The binding
    /// of a session is made once: whoever holds the certificate and knows the start id
    /// still has to hold the private key of the start.
    HolderMismatch,

    /// A command or a renew of a session that is bound to a key came without a proof of
    /// that key, or with one that another key made.
    ProofInvalid,
}

impl Rejection {
    /// Whether the command was refused for a fault of its number in the session: an
    /// old number, one that skips ahead, or the current one with another content. Such
    /// a refusal says the number was not the next one the session expected.
    pub fn is_fault_of_the_numbers(&self) -> bool {
        // Every refusal is named: one added later is classified before it compiles.
        match self {
            Self::SequenceReused { .. } | Self::StaleSequence { .. } | Self::SequenceGap { .. } => {
                true
            }
            Self::NotConfigured
            | Self::ClusterAlreadyConfigured { .. }
            | Self::AlreadyClosed
            | Self::Draining
            | Self::NotSessionOwner
            | Self::NameInUse { .. }
            | Self::NameModeConflict { .. }
            | Self::NotHeld { .. }
            | Self::StaleFence { .. }
            | Self::StaleTarget { .. }
            | Self::ClaimSetFixed
            | Self::InvalidRequest { .. }
            | Self::ClaimNotPermitted { .. }
            | Self::StalePermissions { .. }
            | Self::HolderMismatch
            | Self::ProofInvalid => false,
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::id::ClusterId;
    use crate::id::CommandSeq;
    use crate::resource::NameMode;
    use crate::resource::ResourceName;
    use crate::server::state_machine::InvalidRequest;

    use super::Rejection;

    #[test]
    fn a_fault_of_the_numbers_is_told_from_a_refusal_of_what_the_command_asked() {
        let seq = CommandSeq::FIRST;
        for fault in [
            Rejection::StaleSequence { seq },
            Rejection::SequenceGap {
                seq,
                expected: seq.next(),
            },
            Rejection::SequenceReused { seq },
        ] {
            assert!(fault.is_fault_of_the_numbers(), "{fault:?}");
        }
        for other in [
            Rejection::NotConfigured,
            Rejection::ClusterAlreadyConfigured {
                cluster: ClusterId::mint(),
            },
            Rejection::AlreadyClosed,
            Rejection::Draining,
            Rejection::NotSessionOwner,
            Rejection::ClaimSetFixed,
            Rejection::InvalidRequest {
                reason: InvalidRequest::EmptyBatch,
            },
            Rejection::ClaimNotPermitted {
                name: ResourceName::parse("example.resource").unwrap(),
                mode: NameMode::Exclusive,
            },
            Rejection::StalePermissions { current: None },
            Rejection::HolderMismatch,
            Rejection::ProofInvalid,
        ] {
            assert!(!other.is_fault_of_the_numbers(), "{other:?}");
        }
    }
}
