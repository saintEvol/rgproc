//! Finding the part of a dataset that holds a key or a shard, and the way to it.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::PoisonError;

use crate::cache::CacheError;
use crate::cache::ShardId;
use crate::cache::channel::Expected;
use crate::cache::channel::RemoteDataset;
use crate::cache::dataset::dataset::Dataset;
use crate::cache::dataset::key_place::KeyPlace;
use crate::resource::ResourceName;

impl Dataset {
    /// Where a key is held.
    pub(super) fn where_key(&self, key: &[u8]) -> Result<KeyPlace, CacheError> {
        let Some(layout) = &self.layout else {
            return Ok(KeyPlace::Here);
        };
        let shard = layout.shard_of(key);
        if self.owns(shard) {
            return Ok(KeyPlace::Here);
        }
        let name = self.spec.dataset.shard_name(shard);
        let expected = Expected::Shard {
            count: layout.count(),
            shard,
        };
        Ok(KeyPlace::There(self.remote(&name, expected)?))
    }

    /// Whether this process holds the name of the shard.
    pub(super) fn owns(&self, shard: ShardId) -> bool {
        self.hosted.get().is_some_and(|hosted| hosted.covers(shard))
    }

    /// The holder of the whole dataset, where another process commits its changes.
    pub(super) fn source_remote(&self) -> Result<Arc<RemoteDataset>, CacheError> {
        self.remote(&self.spec.dataset.source_name(), Expected::Dataset)
    }

    /// The part of the dataset held under `name`, reached over the data channel.
    pub(super) fn remote(
        &self,
        name: &ResourceName,
        expected: Expected,
    ) -> Result<Arc<RemoteDataset>, CacheError> {
        let mut remotes = self.lock();
        if let Some(remote) = remotes.get(name) {
            return Ok(Arc::clone(remote));
        }
        let cluster = self.cluster.as_ref().ok_or(CacheError::Unavailable(
            "the dataset is shared, and this process reaches no directory".to_owned(),
        ))?;
        let remote = Arc::new(
            RemoteDataset::new(
                self.spec.dataset.clone(),
                self.spec.encoding.clone(),
                expected,
                name.clone(),
                cluster.directory().clone(),
                cluster.tls(),
                Arc::clone(&self.traffic),
            )
            .map_err(|error| CacheError::Unavailable(error.to_string()))?,
        );
        remotes.insert(name.clone(), Arc::clone(&remote));
        Ok(remote)
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<ResourceName, Arc<RemoteDataset>>> {
        self.remotes.lock().unwrap_or_else(PoisonError::into_inner)
    }
}
