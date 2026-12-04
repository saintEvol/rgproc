use bytes::Bytes;
use futures::future::BoxFuture;

use crate::cache::SourceError;

/// Reads one key of a dataset back, for a cache that fills itself on demand.
pub trait KeyLoader: Send + Sync {
    /// The value of the key where the dataset is stored, or `None` when it has none.
    fn load<'a>(&'a self, key: &'a [u8]) -> BoxFuture<'a, Result<Option<Bytes>, SourceError>>;
}
