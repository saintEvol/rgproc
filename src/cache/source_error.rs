use std::fmt;

use crate::cache::DataCursor;
use crate::cache::HistoryId;

/// Why the source of a dataset did not answer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SourceError {
    /// The source cannot be reached, or failed, for the reason given.
    Unavailable(String),
    /// The source may have committed the write before the answer was lost.
    Indeterminate(String),
    /// The source is of another history than the cursor named. A view of the history
    /// before has to be loaded again.
    HistoryChanged { left: HistoryId },
    /// The changes after the cursor are no longer kept. `earliest` is the oldest
    /// change the source still has, which is after the cursor.
    Compacted { earliest: DataCursor },
    /// The caller may not do that with the dataset.
    NotPermitted,
    /// A conditional change found its key at `found`, not where it expected it.
    Conflict { found: DataCursor },
    /// The source serves as many snapshots as it can at once, and every one is being
    /// read. The caller asks again later.
    Busy,
    /// The request, or the answer it asks for, is larger than the source takes at
    /// once. Sending it again does not help.
    TooLarge,
    /// The authoritative in-memory dataset cannot fit the change.
    Capacity,
}

impl fmt::Display for SourceError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unavailable(reason) => write!(f, "the source of the dataset failed: {reason}"),
            Self::Indeterminate(reason) => write!(f, "the write's outcome is unknown: {reason}"),
            Self::HistoryChanged { left } => {
                write!(
                    f,
                    "the source of the dataset is of another history than {left}"
                )
            }
            Self::Compacted { earliest } => write!(
                f,
                "the source of the dataset keeps its changes only from {earliest}"
            ),
            Self::NotPermitted => write!(f, "the caller may not do that with the dataset"),
            Self::Conflict { found } => {
                write!(f, "the key is at {found}, not where the change expected it")
            }
            Self::Busy => write!(
                f,
                "the source of the dataset serves as many snapshots as it can at once"
            ),
            Self::TooLarge => write!(f, "the request is larger than the source takes in at once"),
            Self::Capacity => write!(f, "the change exceeds the source's dataset capacity"),
        }
    }
}

impl std::error::Error for SourceError {}
