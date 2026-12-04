use std::fmt;

use crate::client::lost_reason::LostReason;
use crate::id::BootId;
use crate::id::ClusterId;
use crate::id::CommandSeq;
use crate::id::SessionId;
use crate::protocol::Refusal;
use crate::protocol::UnavailableReason;
use crate::resource::ResourceName;
use crate::server::state_machine::Rejection;

/// Why a request of a client failed.
///
/// The kinds are kept apart because the caller acts differently on each: a rejection is
/// final for the command, an unavailable directory took nothing, an indeterminate
/// command may still commit and has to be resent with its identity, and a lost session
/// ends every claim it held.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClientError {
    /// The directory committed a refusal. The outcome is final for that command.
    Rejected(Rejection),

    /// A node refused the request before anything entered the log.
    Refused(Refusal),

    /// No node took the command, or no authoritative answer exists.
    Unavailable(UnavailableReason),

    /// A node may have taken the command and its outcome is unknown. The client keeps
    /// resending it with the same `(session, seq)`; nothing new is issued until it
    /// settles.
    Indeterminate {
        session: SessionId,
        seq: CommandSeq,
        reason: UnavailableReason,
    },

    /// The session ended for this client. It no longer owns anything.
    Lost(LostReason),

    /// This process start already has a registration or is finishing one.
    RegistrationInUse { boot: BootId },

    /// The holder asked to drain the session: it takes no new work from that moment,
    /// while work in flight may finish. It still holds its names. It admits again once
    /// every drain asked for is decided as one that no node took or that the directory
    /// refused, which the caller of the drain is told with [`ClientError::Unavailable`]
    /// and [`ClientError::Rejected`], and none was applied. A drain answered with no
    /// answer keeps the question open until one after it is refused for good.
    Draining,

    /// A node serves another cluster than the client fixed.
    ClusterMismatch {
        expected: ClusterId,
        served: ClusterId,
    },

    /// The registration does not hold the name the request is about.
    NotHeld { name: ResourceName },

    /// No command of the session has an unknown outcome to settle.
    NothingPending,

    /// A node answered in a way the client cannot act on.
    Protocol(String),
}

impl fmt::Display for ClientError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Rejected(rejection) => {
                write!(f, "the directory refused the command: {rejection:?}")
            }
            Self::Refused(refusal) => write!(f, "a node refused the request: {refusal:?}"),
            Self::Unavailable(reason) => write!(f, "no authoritative answer: {reason:?}"),
            Self::Indeterminate {
                session,
                seq,
                reason,
            } => write!(
                f,
                "the outcome of command {seq} of session {session} is unknown ({reason:?})"
            ),
            Self::Lost(reason) => write!(f, "the session lost its ownership: {reason:?}"),
            Self::RegistrationInUse { boot } => {
                write!(
                    f,
                    "process start {boot} already has a registration in progress"
                )
            }
            Self::Draining => {
                write!(f, "the session was asked to drain and takes no new work")
            }
            Self::ClusterMismatch { expected, served } => write!(
                f,
                "a node serves cluster {served}, not the expected cluster {expected}"
            ),
            Self::NotHeld { name } => write!(f, "the registration does not hold {name}"),
            Self::NothingPending => write!(f, "no command of the session is waiting to settle"),
            Self::Protocol(reason) => write!(f, "a node answered unexpectedly: {reason}"),
        }
    }
}

impl std::error::Error for ClientError {}
