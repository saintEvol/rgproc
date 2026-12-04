use std::fmt;

use serde::Deserialize;
use serde::Serialize;
use uuid::Uuid;

use crate::id::ClusterId;

/// Identity of one session, minted by the directory when the `Open` first takes effect.
///
/// The id is derived from the cluster and the log position of that `Open`. Log positions
/// never repeat inside one cluster history, so a session id is never reused there.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct SessionId(Uuid);

impl SessionId {
    /// Mint the session id for an `Open` applied at `log_position`.
    pub fn from_log_position(cluster: ClusterId, log_position: u64) -> Self {
        let (cluster_prefix, _) = cluster.as_uuid().as_u64_pair();
        Self(Uuid::from_u64_pair(cluster_prefix, log_position))
    }

    /// Wrap an id that already exists, for example read back from the directory.
    pub const fn from_uuid(uuid: Uuid) -> Self {
        Self(uuid)
    }
}

impl fmt::Display for SessionId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0.hyphenated())
    }
}
