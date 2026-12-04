use std::fmt;

use crate::cache::CacheError;
use crate::cache::DatasetId;
use crate::validation_error::ValidationError;

/// Why a dataset could not be attached.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AttachError {
    /// A name or a label of the specification is not valid.
    Invalid(ValidationError),
    /// A sharded dataset has to say how many shards it has.
    ShardsMissing,
    /// Only a sharded dataset says how many shards it has.
    ShardsUnused,
    /// A sharded or replicated dataset is reached through the directory, and this
    /// runtime has none.
    NoDirectory,
    /// This process was given a source, and holds no name of the dataset to host with.
    NothingToHost,
    /// This process holds a name of the dataset to host with, and was given no source.
    NoSource,
    /// The dataset is attached already with another specification or has a host
    /// under this registration.
    AlreadyAttached(DatasetId),
    /// The view of the dataset could not be loaded.
    Load(CacheError),
    /// The data channel of this process could not be set up, for the reason given.
    Channel(String),
    /// The data endpoint of this process could not be published in the directory.
    Publish(String),
}

impl fmt::Display for AttachError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Invalid(error) => write!(f, "{error}"),
            Self::ShardsMissing => write!(f, "a sharded dataset has to say how many shards it has"),
            Self::ShardsUnused => write!(f, "only a sharded dataset says how many shards it has"),
            Self::NoDirectory => write!(
                f,
                "a dataset that is shared needs a runtime with a directory"
            ),
            Self::NothingToHost => write!(
                f,
                "a source was given, and this process holds no name of the dataset"
            ),
            Self::NoSource => write!(
                f,
                "this process holds a name of the dataset, and was given no source"
            ),
            Self::AlreadyAttached(dataset) => {
                write!(f, "the dataset {dataset} already has an attachment")
            }
            Self::Load(error) => write!(f, "the dataset could not be loaded: {error}"),
            Self::Channel(reason) => write!(f, "the data channel could not be set up: {reason}"),
            Self::Publish(reason) => write!(
                f,
                "the data endpoint could not be published in the directory: {reason}"
            ),
        }
    }
}

impl std::error::Error for AttachError {}

impl From<ValidationError> for AttachError {
    fn from(error: ValidationError) -> Self {
        Self::Invalid(error)
    }
}
