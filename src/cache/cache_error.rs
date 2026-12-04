use std::fmt;

use crate::cache::ChangeRequest;
use crate::cache::DataCursor;
use crate::cache::Interrupt;

/// Why a call on a dataset did not do what was asked.
///
/// The outcomes that guide a caller are apart from one another: a view that is not
/// loaded, one that lost confirmation, a process that may not do it, and an on-demand
/// cache that holds nothing for a key and has nothing to fill it from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CacheError {
    /// The view holds nothing yet: it is initializing, or still loading.
    NotLoaded,
    /// The view is not continuously confirmed. `get_stale` returns it as it is.
    Interrupted(Interrupt),
    /// This process may not do that with the dataset.
    NotPermitted,
    /// An on-demand cache holds nothing for the key, and the layer it fills itself
    /// from had nothing either. That layer may not hold every key of the dataset, so
    /// whether the dataset has the key is not known here. A full view answers `None`
    /// instead.
    Miss,
    /// The dataset does not fit the capacity this process gave it.
    Capacity,
    /// The change, or the reading, is larger than the data channel carries: it has
    /// more changes than are taken in at once, or more bytes than fit in one message.
    /// Sending it again does not help.
    TooLarge,
    /// The changes of one request of a sharded dataset are not all in one shard. What
    /// has to change several shards together is for the store behind the dataset.
    AcrossShards,
    /// The source refused a conditional change: the key is at `found`, not where the
    /// change expected it.
    Conflict { found: DataCursor },
    /// The deadline passed before the view applied the cursor. `applied` is where the
    /// view was, or `None` when it was not at any cursor.
    Timeout { applied: Option<DataCursor> },
    /// The source of the dataset could not be reached, or failed, for the reason given.
    Unavailable(String),
    /// The source may have committed the write. Resubmit this exact request to
    /// recover the outcome, including when `put` or `delete` created its id.
    Indeterminate {
        request: ChangeRequest,
        reason: String,
    },
}

impl fmt::Display for CacheError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotLoaded => write!(f, "the dataset is not loaded in this process"),
            Self::Interrupted(interrupt) => write!(f, "the view is interrupted: {interrupt:?}"),
            Self::NotPermitted => write!(f, "this process may not do that with the dataset"),
            Self::Miss => write!(f, "the key is not held here, and nothing filled it"),
            Self::Capacity => write!(f, "the dataset does not fit the capacity of this process"),
            Self::TooLarge => write!(
                f,
                "the change, or the answer to the reading, is larger than the data channel carries"
            ),
            Self::AcrossShards => write!(
                f,
                "the changes of one request of a sharded dataset have to be in one shard"
            ),
            Self::Conflict { found } => {
                write!(f, "the key is at {found}, not where the change expected it")
            }
            Self::Timeout {
                applied: Some(applied),
            } => {
                write!(
                    f,
                    "the view is applied to {applied}, and the deadline passed"
                )
            }
            Self::Timeout { applied: None } => {
                write!(f, "the view is at no cursor, and the deadline passed")
            }
            Self::Unavailable(reason) => write!(f, "the source of the dataset failed: {reason}"),
            Self::Indeterminate { request, reason } => {
                write!(
                    f,
                    "the outcome of write {} is unknown: {reason}",
                    request.id
                )
            }
        }
    }
}

impl From<crate::cache::SourceError> for CacheError {
    fn from(error: crate::cache::SourceError) -> Self {
        use crate::cache::SourceError;
        match error {
            SourceError::Unavailable(reason) | SourceError::Indeterminate(reason) => {
                Self::Unavailable(reason)
            }
            SourceError::HistoryChanged { .. } => Self::Interrupted(Interrupt::HistoryChanged),
            SourceError::Compacted { .. } => Self::Interrupted(Interrupt::Behind),
            SourceError::NotPermitted => Self::NotPermitted,
            SourceError::Busy => Self::Unavailable(error.to_string()),
            SourceError::Conflict { found } => Self::Conflict { found },
            SourceError::TooLarge => Self::TooLarge,
            SourceError::Capacity => Self::Capacity,
        }
    }
}

impl std::error::Error for CacheError {}
