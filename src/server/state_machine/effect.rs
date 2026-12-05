use crate::id::ClusterId;
use crate::id::Revision;
use crate::id::SessionId;
use crate::resource::ResourceName;

/// What an applied entry changed, for the components that observe the state machine:
/// persistence turns the changes into writes, watchers filter them by name and the
/// leader's lease observation tracks the sessions.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Effect {
    /// The cluster now has its identity and lease policy.
    ClusterConfigured { cluster: ClusterId },

    /// An `Open` or an effective `Renew` was applied, so the session's lease is
    /// observed from here.
    LeaseObserved {
        session: SessionId,
        revision: Revision,
    },

    /// The record of the session was written: it opened, it applied a sequenced command,
    /// or an effective renew or a repeated `Open` moved its lease.
    SessionChanged { session: SessionId },

    /// The session ended, by `Close` or by reclamation.
    SessionRemoved { session: SessionId },

    /// The record of the name changed: members, phases, endpoints, or the name itself
    /// was removed with its last member.
    NameChanged { name: ResourceName },

    /// The permissions changed: the grants of a principal were replaced.
    PermissionsChanged,
}
