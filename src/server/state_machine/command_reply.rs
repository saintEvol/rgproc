use std::fmt;

use serde::Deserialize;
use serde::Serialize;

use crate::endpoint::EndpointSlot;
use crate::endpoint::EndpointSpec;
use crate::holder::HolderKey;
use crate::id::Revision;
use crate::id::SessionId;
use crate::resource::Hold;

use crate::server::state_machine::ExpiryMiss;
use crate::server::state_machine::LeasePolicy;
use crate::server::state_machine::Rejection;
use crate::server::state_machine::SessionCommand;

/// The result of applying one command, produced by the state machine and returned to
/// the caller only after the entry is applied.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CommandReply {
    Opened {
        session: SessionId,
        lease: LeasePolicy,
        /// The key the session is bound to, if it is bound to one.
        holder: Option<HolderKey>,
    },

    /// Every name of the `AcquireAll` is granted and in `Starting`.
    Granted {
        grants: Vec<Hold>,
    },

    Ready,

    EndpointPublished,

    EndpointWithdrawn,

    Suspended,

    EndpointChanged {
        slot: EndpointSlot,
        endpoint: Option<EndpointSpec>,
    },

    Renewed {
        revision: Revision,
    },

    /// The `ExpireIf` reclaimed the session and every name it held.
    Expired {
        session: SessionId,
    },

    /// The `ExpireIf` found its condition no longer true and changed nothing.
    ExpiryNotApplicable {
        reason: ExpiryMiss,
    },

    Drained,

    Closed,

    ClusterConfigured,

    /// The permissions of a principal are as the `SetClaimPermissions` asked. They were
    /// made so at `revision`, or were so already: a request sent again changes nothing.
    PermissionsSet {
        revision: Option<Revision>,
    },

    /// The entry carried no session command: it changed the membership of the cluster,
    /// or nothing. A management request or the leader alone produces such an entry, and
    /// it has no result beyond having been applied.
    NoCommand,

    Rejected(Rejection),
    /// A new or confirmed single grant, independent of the session's other names.
    Claimed {
        hold: Hold,
    },
    /// The exact hold has been removed.
    Released,
}

impl CommandReply {
    /// Whether this is the reply the state machine gives to `body` when it does not
    /// refuse it: a reply of another kind did not answer that command.
    pub(crate) fn answers(&self, body: &SessionCommand) -> bool {
        matches!(
            (body, self),
            (SessionCommand::AcquireAll { .. }, Self::Granted { .. })
                | (SessionCommand::ClaimOne { .. }, Self::Claimed { .. })
                | (SessionCommand::ReleaseOne { .. }, Self::Released)
                | (SessionCommand::Ready { .. }, Self::Ready)
                | (
                    SessionCommand::PublishEndpoint { .. },
                    Self::EndpointPublished
                )
                | (
                    SessionCommand::WithdrawEndpoint { .. },
                    Self::EndpointWithdrawn
                )
                | (SessionCommand::Suspend { .. }, Self::Suspended)
                | (
                    SessionCommand::ReplaceEndpoint { .. },
                    Self::EndpointChanged { .. }
                )
                | (SessionCommand::Drain, Self::Drained)
                | (SessionCommand::Close, Self::Closed)
        )
    }
}

impl fmt::Display for CommandReply {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Opened { session, .. } => write!(f, "Opened({session})"),
            Self::Granted { grants } => write!(f, "Granted({} names)", grants.len()),
            Self::Ready => write!(f, "Ready"),
            Self::EndpointPublished => write!(f, "EndpointPublished"),
            Self::EndpointWithdrawn => write!(f, "EndpointWithdrawn"),
            Self::Suspended => write!(f, "Suspended"),
            Self::EndpointChanged { slot, endpoint } => match endpoint {
                Some(endpoint) => write!(f, "EndpointChanged({slot} to {})", endpoint.endpoint_id),
                None => write!(f, "EndpointChanged({slot} withdrawn)"),
            },
            Self::Renewed { revision } => write!(f, "Renewed(at {revision})"),
            Self::Expired { session } => write!(f, "Expired({session})"),
            Self::ExpiryNotApplicable { reason } => write!(f, "ExpiryNotApplicable({reason:?})"),
            Self::Drained => write!(f, "Drained"),
            Self::Closed => write!(f, "Closed"),
            Self::Claimed { hold } => write!(f, "Claimed({})", hold.name),
            Self::Released => write!(f, "Released"),
            Self::ClusterConfigured => write!(f, "ClusterConfigured"),
            Self::PermissionsSet { revision } => {
                write!(f, "PermissionsSet(at {revision:?})")
            }
            Self::NoCommand => write!(f, "NoCommand"),
            Self::Rejected(rejection) => write!(f, "Rejected({rejection:?})"),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use crate::endpoint::EndpointSlot;
    use crate::id::ClusterId;
    use crate::id::Revision;
    use crate::id::SessionId;
    use crate::resource::Claim;
    use crate::resource::GrantFence;
    use crate::resource::Hold;
    use crate::resource::ResourceName;
    use crate::server::state_machine::ExpiryMiss;
    use crate::server::state_machine::LeasePolicy;
    use crate::server::state_machine::Rejection;
    use crate::server::state_machine::SessionCommand;

    use super::CommandReply;

    #[test]
    fn a_reply_answers_the_command_whose_result_it_is_and_no_other() {
        let name = ResourceName::parse("example.resource").unwrap();
        let hold = || {
            Hold::new(
                name.clone(),
                GrantFence::new(ClusterId::mint(), name.clone(), 1),
            )
        };
        let slot = EndpointSlot::parse("rpc").unwrap();
        let pairs = [
            (
                SessionCommand::Ready {
                    publications: Vec::new(),
                },
                CommandReply::Ready,
            ),
            (
                SessionCommand::Suspend {
                    holds: vec![hold()],
                },
                CommandReply::Suspended,
            ),
            (SessionCommand::Drain, CommandReply::Drained),
            (SessionCommand::Close, CommandReply::Closed),
            (
                SessionCommand::ReplaceEndpoint {
                    hold: hold(),
                    slot: slot.clone(),
                    expected: None,
                    replacement: None,
                },
                CommandReply::EndpointChanged {
                    slot: slot.clone(),
                    endpoint: None,
                },
            ),
            (
                SessionCommand::AcquireAll {
                    claims: vec![Claim::exclusive(&name)],
                },
                CommandReply::Granted { grants: Vec::new() },
            ),
        ];

        // Each result answers its own command, and no other.
        for (index, (asked, reply)) in pairs.iter().enumerate() {
            assert!(reply.answers(asked), "{reply} answers {asked}");
            for (other, _) in pairs
                .iter()
                .enumerate()
                .filter(|(at, _)| *at != index)
                .map(|(_, pair)| pair)
            {
                assert!(!reply.answers(other), "{reply} does not answer {other}");
            }
        }

        // What is no result of a session command answers none.
        let session = SessionId::from_log_position(ClusterId::mint(), 1);
        let lease = LeasePolicy::new(Duration::from_secs(15)).unwrap();
        let no_answers = [
            CommandReply::Opened {
                session,
                lease,
                holder: None,
            },
            CommandReply::Renewed {
                revision: Revision::new(3),
            },
            CommandReply::Expired { session },
            CommandReply::ExpiryNotApplicable {
                reason: ExpiryMiss::RenewAdvanced,
            },
            CommandReply::ClusterConfigured,
            CommandReply::NoCommand,
            CommandReply::Rejected(Rejection::NotConfigured),
        ];
        for reply in &no_answers {
            for (asked, _) in &pairs {
                assert!(!reply.answers(asked), "{reply} answers {asked}");
            }
        }
    }
}
