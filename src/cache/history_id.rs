use std::fmt;

use uuid::Uuid;

/// The identity of one history of a dataset.
///
/// The source of the dataset keeps it as long as it can prove that its changes are
/// continuous. A source that was rebuilt from scratch starts another history, and
/// cursors of the one before no longer say anything about it.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, serde::Serialize, serde::Deserialize,
)]
pub struct HistoryId(Uuid);

impl HistoryId {
    /// The identity of a history that starts now.
    pub fn mint() -> Self {
        Self(Uuid::new_v4())
    }
}

impl fmt::Display for HistoryId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl std::str::FromStr for HistoryId {
    type Err = uuid::Error;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        text.parse().map(Self)
    }
}
