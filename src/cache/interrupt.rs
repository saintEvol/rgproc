/// Why the view of a dataset in a process is not continuously confirmed.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Interrupt {
    /// The source of the dataset cannot be reached. The view is the last complete one.
    Disconnected,
    /// The source of the dataset started another history: it was rebuilt, and nothing
    /// says what became of the changes of the history before.
    HistoryChanged,
    /// The view fell behind what the source of the dataset still keeps of its changes.
    /// It is loaded again from a snapshot.
    Behind,
    /// The dataset grew past the capacity of this process. The view keeps its
    /// last complete revision within the budget.
    Capacity,
    /// The process may not read the dataset, as the source of it says.
    NotPermitted,
    /// The process hosted part of the dataset under a name, and lost the name.
    NotHeld,
    /// Loading the dataset failed, for the reason given.
    Load(String),
}

/// What a failure of the source means for the view of it.
impl From<crate::cache::SourceError> for Interrupt {
    fn from(error: crate::cache::SourceError) -> Self {
        use crate::cache::SourceError;
        match error {
            SourceError::Unavailable(_) | SourceError::Indeterminate(_) => Interrupt::Disconnected,
            SourceError::HistoryChanged { .. } => Interrupt::HistoryChanged,
            SourceError::Compacted { .. } => Interrupt::Behind,
            SourceError::NotPermitted => Interrupt::NotPermitted,
            SourceError::Capacity => Interrupt::Capacity,
            SourceError::Conflict { found } => {
                Interrupt::Load(format!("a change was refused at {found}"))
            }
            SourceError::Busy => {
                Interrupt::Load("the source serves as many snapshots as it can at once".to_owned())
            }
            SourceError::TooLarge => {
                Interrupt::Load("a request is larger than the source takes in at once".to_owned())
            }
        }
    }
}

/// What a failure of a call on the dataset means for the view of it.
impl From<crate::cache::CacheError> for Interrupt {
    fn from(error: crate::cache::CacheError) -> Self {
        use crate::cache::CacheError;
        match error {
            CacheError::Interrupted(interrupt) => interrupt,
            CacheError::Capacity => Interrupt::Capacity,
            CacheError::NotPermitted => Interrupt::NotPermitted,
            CacheError::Unavailable(_) | CacheError::Indeterminate { .. } => {
                Interrupt::Disconnected
            }
            other => Interrupt::Load(other.to_string()),
        }
    }
}
