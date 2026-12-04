use std::fmt;

use serde::Deserialize;
use serde::Serialize;
use uuid::Uuid;

/// Identity of one arbitration cluster, minted when the cluster is created.
///
/// Clients, voters and protected resources all fix the cluster they accept. Two
/// cluster histories never share an id: a disaster recovery that cannot prove it kept
/// every acknowledged entry proceeds under a new one.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ClusterId(Uuid);

impl ClusterId {
    /// Mint a fresh cluster identity.
    pub fn mint() -> Self {
        Self(Uuid::new_v4())
    }

    /// Wrap an identity that already exists, for example read from configuration.
    pub const fn from_uuid(uuid: Uuid) -> Self {
        Self(uuid)
    }

    pub const fn as_uuid(&self) -> Uuid {
        self.0
    }
}

impl fmt::Display for ClusterId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0.hyphenated())
    }
}
