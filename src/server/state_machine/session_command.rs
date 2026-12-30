use std::fmt;

use serde::Deserialize;
use serde::Serialize;

use crate::endpoint::EndpointSlot;
use crate::endpoint::EndpointSpec;
use crate::id::EndpointId;
use crate::resource::Claim;
use crate::resource::Hold;

use crate::server::state_machine::EndpointPublication;
use crate::server::state_machine::Publication;

/// A sequenced command of one session. Its identity is `(SessionId, seq)`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
// One of these is made per request and carried by value. Boxing its largest payload
// would cost every caller an allocation for the sake of the few largest ones.
#[allow(clippy::large_enum_variant)]
pub enum SessionCommand {
    /// Claim a whole set of names: all of them or none.
    AcquireAll { claims: Vec<Claim> },

    /// Publish endpoints and report the names ready, as one change.
    Ready { publications: Vec<Publication> },

    /// Add one slot to each held name and report them ready in the same apply.
    PublishEndpoint {
        publications: Vec<EndpointPublication>,
        endpoint: EndpointSpec,
    },

    /// Take back the slots still held by a stopped activation. A name whose last
    /// slot is withdrawn returns to Starting.
    WithdrawEndpoint {
        holds: Vec<Hold>,
        slot: EndpointSlot,
        endpoint: EndpointId,
    },

    /// Return held names to `Starting`, keeping their grants.
    Suspend { holds: Vec<Hold> },

    /// Add, replace or withdraw one endpoint of one held name.
    ReplaceEndpoint {
        hold: Hold,
        slot: EndpointSlot,
        /// The endpoint expected in the slot: `None` to require an empty slot.
        expected: Option<EndpointId>,
        /// The new endpoint, or `None` to withdraw.
        replacement: Option<EndpointSpec>,
    },

    /// Withdraw routing for every name of the session, keeping the grants.
    Drain,

    /// Release every name of the session.
    Close,

    /// Add one name, preserving every other grant and publication.
    ClaimOne { claim: Claim },

    /// Withdraw just this generation of the named resource.
    ReleaseOne { hold: Hold },
}

impl fmt::Display for SessionCommand {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::AcquireAll { claims } => write!(f, "AcquireAll({} claims)", claims.len()),
            Self::Ready { publications } => write!(f, "Ready({} names)", publications.len()),
            Self::PublishEndpoint { publications, .. } => {
                write!(f, "PublishEndpoint({} names)", publications.len())
            }
            Self::WithdrawEndpoint { holds, .. } => {
                write!(f, "WithdrawEndpoint({} names)", holds.len())
            }
            Self::Suspend { holds } => write!(f, "Suspend({} names)", holds.len()),
            Self::ReplaceEndpoint {
                hold,
                slot,
                expected,
                ..
            } => match expected {
                Some(id) => write!(f, "ReplaceEndpoint({}, {}, from {id})", hold.name, slot),
                None => write!(
                    f,
                    "ReplaceEndpoint({}, {}, into the empty slot)",
                    hold.name, slot
                ),
            },
            Self::Drain => write!(f, "Drain"),
            Self::Close => write!(f, "Close"),
            Self::ClaimOne { claim } => write!(f, "ClaimOne({})", claim.name),
            Self::ReleaseOne { hold } => write!(f, "ReleaseOne({})", hold.name),
        }
    }
}
