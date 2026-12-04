use std::fmt;

use crate::cache::CacheError;
use crate::cache::DataCursor;
use crate::cache::DatasetId;
use crate::cache::HistoryId;
use crate::cache::Interrupt;
use crate::cache::ShardId;
use crate::cache::SourceError;

/// Why a host did not do what a request asked.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Refusal {
    /// The caller is not allowed to do that with the dataset.
    NotPermitted,
    /// The on-demand layer did not have this key either.
    Miss,
    /// The host is still loading its view.
    NotLoaded,
    /// The host cannot serve its view, for the reason attached.
    Interrupted(Interrupt),
    /// The host cannot retain the requested data within its capacity.
    Capacity,
    /// The source could not confirm the outcome of a write.
    Indeterminate(String),
    /// The host serves another dataset.
    OtherDataset(DatasetId),
    /// The host is not the activation the caller resolved: it was replaced.
    StaleTarget,
    /// The name is held under another grant than the one the caller resolved.
    StaleFence,
    /// The host does not hold the name any more, and stopped serving the dataset.
    NotHeld,
    /// The host does not own the shard the request is about.
    NotOwned(ShardId),
    /// A conditional change found its key elsewhere.
    Conflict { found: DataCursor },
    /// The source of the dataset at the host is of another history than the cursor.
    HistoryChanged { left: HistoryId },
    /// The changes the caller asks for are no longer kept by the host.
    Compacted { earliest: DataCursor },
    /// The snapshot the caller reads a page of is no longer pinned at the host.
    SnapshotGone,
    /// The host pins as many snapshots as it serves at once, and every one is being
    /// read. The caller asks again later.
    Busy,
    /// The request is about more keys than a host takes in at once.
    TooManyKeys,
    /// The request, or the answer it asks for, is larger than the data channel
    /// carries. Sending the request again does not help.
    TooLarge,
    /// Something else failed, as the reason says.
    Failed(String),
}

impl fmt::Display for Refusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotPermitted => write!(f, "the caller may not do that with the dataset"),
            Self::Miss => write!(f, "the on-demand layer did not have the key"),
            Self::NotLoaded => write!(f, "the host has not loaded its view"),
            Self::Interrupted(reason) => write!(f, "the host's view is interrupted: {reason:?}"),
            Self::Capacity => write!(f, "the view does not fit its capacity"),
            Self::Indeterminate(reason) => write!(f, "the write's outcome is unknown: {reason}"),
            Self::OtherDataset(dataset) => write!(f, "the host serves the dataset {dataset}"),
            Self::StaleTarget => write!(f, "the host is not the activation the caller resolved"),
            Self::StaleFence => write!(f, "the name is held under another grant"),
            Self::NotHeld => write!(f, "the host does not hold the name any more"),
            Self::NotOwned(shard) => write!(f, "the host does not own shard {shard}"),
            Self::Conflict { found } => {
                write!(f, "the key is at {found}, not where the change expected it")
            }
            Self::HistoryChanged { left } => {
                write!(f, "the source is of another history than {left}")
            }
            Self::Compacted { earliest } => {
                write!(f, "the host keeps its changes only from {earliest}")
            }
            Self::SnapshotGone => write!(f, "the snapshot is no longer pinned at the host"),
            Self::Busy => write!(
                f,
                "the host serves as many snapshots as it can at once; ask again later"
            ),
            Self::TooManyKeys => write!(
                f,
                "the request is about more keys than are taken in at once"
            ),
            Self::TooLarge => write!(f, "it is larger than the data channel carries"),
            Self::Failed(reason) => write!(f, "{reason}"),
        }
    }
}

impl Refusal {
    /// The refusal that says what came of a change the view of the host did not take
    /// in.
    pub(crate) fn from_cache(error: CacheError) -> Self {
        match error {
            CacheError::Interrupted(Interrupt::NotHeld) => Refusal::NotHeld,
            CacheError::Interrupted(Interrupt::NotPermitted) | CacheError::NotPermitted => {
                Refusal::NotPermitted
            }
            CacheError::Miss => Refusal::Miss,
            CacheError::NotLoaded => Refusal::NotLoaded,
            CacheError::Capacity => Refusal::Capacity,
            CacheError::Indeterminate { reason, .. } => Refusal::Indeterminate(reason),
            CacheError::Interrupted(reason) => Refusal::Interrupted(reason),
            CacheError::Conflict { found } => Refusal::Conflict { found },
            CacheError::TooLarge => Refusal::TooLarge,
            other => Refusal::Failed(other.to_string()),
        }
    }

    /// The refusal that says what a source of a dataset answered.
    pub(crate) fn from_source(error: SourceError) -> Self {
        match error {
            SourceError::Unavailable(reason) => Refusal::Failed(reason),
            SourceError::Indeterminate(reason) => Refusal::Indeterminate(reason),
            SourceError::HistoryChanged { left } => Refusal::HistoryChanged { left },
            SourceError::Compacted { earliest } => Refusal::Compacted { earliest },
            SourceError::NotPermitted => Refusal::NotPermitted,
            SourceError::Busy => Refusal::Busy,
            SourceError::Conflict { found } => Refusal::Conflict { found },
            SourceError::TooLarge => Refusal::TooLarge,
            SourceError::Capacity => Refusal::Capacity,
        }
    }
}
