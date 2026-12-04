use std::sync::Arc;
use std::time::Instant;

use bytes::Bytes;

use crate::cache::CacheError;
use crate::cache::CacheStatus;
use crate::cache::Change;
use crate::cache::ChangeRequest;
use crate::cache::DataCursor;
use crate::cache::DatasetSpec;
use crate::cache::Entry;
use crate::cache::ReadSet;
use crate::cache::StaleRead;
use crate::cache::WriteReceipt;
use crate::cache::dataset::Dataset;

/// A dataset as one caller of this process uses it.
///
/// Every caller that attached the same dataset shares one view of it. What a handle
/// does with the dataset is limited by the access the specification gave it.
#[derive(Clone)]
pub struct DatasetCache {
    dataset: Arc<Dataset>,
}

impl DatasetCache {
    /// How the dataset is placed, encoded and bounded in this process.
    pub fn spec(&self) -> &DatasetSpec {
        self.dataset.spec()
    }

    /// Read a key.
    ///
    /// `Ok(None)` says the dataset has no such key at the cursor of this view. An
    /// on-demand cache fills a key it lacks from where the dataset is stored, and
    /// answers [`CacheError::Miss`] when that has nothing either.
    pub async fn get(&self, key: &[u8]) -> Result<Option<Bytes>, CacheError> {
        self.dataset.get(key).await
    }

    /// Read several keys of one revision of the view.
    pub async fn get_many(&self, keys: &[&[u8]]) -> Result<ReadSet, CacheError> {
        self.dataset.get_many(keys).await
    }

    /// Read a key from the view as it is, also when the view is no longer confirmed.
    ///
    /// The value and its view's cursor are read together. A key whose shard another
    /// process holds is an error here.
    pub fn get_stale(&self, key: &[u8]) -> Result<StaleRead, CacheError> {
        self.dataset.get_stale(key)
    }

    /// The cursor the key was last set or removed at, as the view knows it, or `None`
    /// when the view knows neither.
    ///
    /// It is what a conditional change, a `Change::put_if` or a `Change::delete_if`,
    /// expects to find the key at, and is of the view at the cursor [`DatasetCache::status`]
    /// reports. Only a key of a shard this process holds is known here.
    pub fn cursor_of(&self, key: &[u8]) -> Result<Option<DataCursor>, CacheError> {
        self.dataset.cursor_of(key)
    }

    /// Set a key.
    ///
    /// An uncertain outcome returns the original request in [`CacheError::Indeterminate`].
    /// Use [`Self::submit`] with a retained request if the caller may cancel the future.
    pub async fn put(
        &self,
        key: impl Into<Vec<u8>>,
        value: impl Into<Bytes>,
    ) -> Result<WriteReceipt, CacheError> {
        self.dataset
            .commit(ChangeRequest::one(Change::put(key, value)))
            .await
    }

    /// Remove a key.
    ///
    /// An uncertain outcome returns the original request in [`CacheError::Indeterminate`].
    pub async fn delete(&self, key: impl Into<Vec<u8>>) -> Result<WriteReceipt, CacheError> {
        self.dataset
            .commit(ChangeRequest::one(Change::delete(key)))
            .await
    }

    /// Change several keys as one step: every change applies, or none does.
    ///
    /// An uncertain outcome returns the original request in [`CacheError::Indeterminate`].
    pub async fn write(
        &self,
        changes: impl IntoIterator<Item = Change>,
    ) -> Result<WriteReceipt, CacheError> {
        self.dataset
            .commit(ChangeRequest::transaction(changes))
            .await
    }

    /// Commit a request the caller keeps the id of.
    ///
    /// A request that is sent again under its id is answered with the receipt of its
    /// first application. A caller whose first send did not come back sends it again.
    pub async fn submit(&self, request: ChangeRequest) -> Result<WriteReceipt, CacheError> {
        self.dataset.commit(request).await
    }

    /// Resolve once the view of this process is ready to be read.
    ///
    /// A view that is loading becomes ready once it is complete. When the deadline
    /// passes first, what comes back says why the view is not ready.
    pub async fn wait_ready(&self, deadline: Instant) -> Result<(), CacheError> {
        self.dataset.wait_ready(deadline).await
    }

    /// Resolve once the view of this process applied `cursor` or beyond it.
    pub async fn wait_applied(
        &self,
        cursor: DataCursor,
        deadline: Instant,
    ) -> Result<(), CacheError> {
        self.dataset.wait_applied(cursor, deadline).await
    }

    /// Where the view of this process is, and what it holds.
    pub fn status(&self) -> CacheStatus {
        self.dataset.status()
    }

    /// Every key and value of the view, in key order.
    ///
    /// A process that hosted part of the dataset and lost the name it hosts it under
    /// holds no view of the dataset any more, and answers with that.
    pub fn entries(&self) -> Result<Vec<Entry>, CacheError> {
        self.dataset.entries()
    }

    pub(crate) fn of(dataset: Arc<Dataset>) -> Self {
        Self { dataset }
    }
}

impl std::fmt::Debug for DatasetCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DatasetCache")
            .field("dataset", &self.spec().dataset)
            .field("status", &self.status())
            .finish()
    }
}
