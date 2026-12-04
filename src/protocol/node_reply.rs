use serde::Deserialize;
use serde::Serialize;

use crate::id::ClusterId;
use crate::id::Revision;
use crate::protocol::LeaderHint;
use crate::protocol::Refusal;
use crate::protocol::UnavailableReason;

/// The answer of one node to one request.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum NodeReply<T> {
    /// The node answered for the cluster.
    Answered {
        cluster: ClusterId,
        /// The log position the answer was read or applied at.
        revision: Option<Revision>,
        value: T,
    },

    /// The node refused the request itself; nothing entered the log.
    Refused { cluster: ClusterId, reason: Refusal },

    /// Another node has to take the request. The request was not taken here.
    Forward {
        cluster: ClusterId,
        leader: Option<LeaderHint>,
    },

    /// The node cannot say what became of the request, which may still commit: it took
    /// the entry and dropped it when it adopted another leader, or it stopped before it
    /// could answer. Resend the request with the same identity.
    Unknown {
        cluster: ClusterId,
        leader: Option<LeaderHint>,
    },

    /// No authoritative answer exists right now.
    Unavailable {
        cluster: ClusterId,
        reason: UnavailableReason,
    },
}

impl<T> NodeReply<T> {
    /// The cluster the node that answered serves.
    pub fn cluster(&self) -> ClusterId {
        match self {
            Self::Answered { cluster, .. }
            | Self::Refused { cluster, .. }
            | Self::Forward { cluster, .. }
            | Self::Unknown { cluster, .. }
            | Self::Unavailable { cluster, .. } => *cluster,
        }
    }

    /// The leader the node names for the next attempt, if it names one.
    pub fn leader(&self) -> Option<&LeaderHint> {
        match self {
            Self::Forward { leader, .. } | Self::Unknown { leader, .. } => leader.as_ref(),
            _ => None,
        }
    }
}
