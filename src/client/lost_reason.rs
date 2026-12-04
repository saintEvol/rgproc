use serde::Deserialize;
use serde::Serialize;

use crate::id::ClusterId;

/// Why a registration no longer owns anything.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LostReason {
    /// No renew was confirmed within the local admission window.
    LeaseExpired,
    /// The directory reported the session gone: it was reclaimed or closed elsewhere.
    Revoked,
    /// A node serves another cluster than the client fixed.
    ClusterMismatch {
        expected: ClusterId,
        served: ClusterId,
    },
    /// The registration was closed by this client.
    Closed,
    /// A command a node may have taken was refused by every node it was sent to
    /// again, before their log, for longer than the client gives an operation while
    /// the command was in flight. The session cannot go on past a command nobody
    /// answers, and whether the node that took it applied it is not known: the
    /// session ends, so that nobody waits for it for good.
    Refused,
}
