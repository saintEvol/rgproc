use crate::cache::Access;
use crate::cache::Allowed;
use crate::cache::AttachError;
use crate::cache::CacheMode;
use crate::cache::DatasetId;
use crate::cache::Encoding;
use crate::cache::ShardCount;
use crate::validation_error::ValidationError;

/// How a process takes part in a dataset.
///
/// The processes that share a dataset agree on everything in it but the capacity and
/// the access, which are those of one process. The placement, the encoding and the
/// shard count travel with the endpoint a host publishes, and a process that finds
/// another one there does not use the endpoint.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DatasetSpec {
    pub dataset: DatasetId,
    pub mode: CacheMode,
    pub encoding: Encoding,
    /// The decoded bytes this process keeps for the dataset at most. A view that grows
    /// past it loses its readiness.
    pub capacity: usize,
    /// How many shards the dataset has. A sharded dataset says it; no other does.
    pub shards: Option<ShardCount>,
    /// What the handles of this process may do.
    pub access: Access,
    /// Who may read the dataset, and who may change it.
    pub allowed: Allowed,
}

impl DatasetSpec {
    /// A dataset that lives in this process alone.
    pub fn local(dataset: DatasetId, encoding: Encoding, capacity: usize) -> Self {
        Self {
            dataset,
            mode: CacheMode::Local,
            encoding,
            capacity,
            shards: None,
            access: Access::ReadWrite,
            allowed: Allowed::default(),
        }
    }

    /// A dataset whose shards are owned by the holders of their names.
    pub fn sharded(
        dataset: DatasetId,
        encoding: Encoding,
        capacity: usize,
        shards: ShardCount,
        allowed: Allowed,
    ) -> Self {
        Self {
            dataset,
            mode: CacheMode::Sharded,
            encoding,
            capacity,
            shards: Some(shards),
            access: Access::ReadWrite,
            allowed,
        }
    }

    /// A dataset of which every process of the cluster holds every key.
    pub fn replicated(
        dataset: DatasetId,
        encoding: Encoding,
        capacity: usize,
        allowed: Allowed,
    ) -> Self {
        Self {
            dataset,
            mode: CacheMode::Replicated,
            encoding,
            capacity,
            shards: None,
            access: Access::ReadWrite,
            allowed,
        }
    }

    /// What this process may ask of the dataset.
    pub fn access(mut self, access: Access) -> Self {
        self.access = access;
        self
    }

    /// Check what the mode of the dataset requires of the rest.
    pub(crate) fn check(&self) -> Result<(), AttachError> {
        if self.shards.is_some_and(|shards| shards.get() == 0) {
            return Err(AttachError::Invalid(ValidationError::new(
                "shard count",
                "is zero",
            )));
        }
        match (self.mode, self.shards) {
            (CacheMode::Sharded, Some(_)) | (CacheMode::Local | CacheMode::Replicated, None) => {}
            (CacheMode::Sharded, None) => return Err(AttachError::ShardsMissing),
            (_, Some(_)) => return Err(AttachError::ShardsUnused),
        }
        Ok(())
    }
}
