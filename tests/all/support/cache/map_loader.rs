use std::collections::HashMap;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use bytes::Bytes;
use futures::future::BoxFuture;

use rgproc::cache::KeyLoader;
use rgproc::cache::SourceError;

/// A store behind a dataset that holds a map, and can be changed from the test.
#[derive(Clone, Default)]
pub(crate) struct MapLoader {
    values: Arc<Mutex<HashMap<Vec<u8>, Bytes>>>,
    reads: Arc<AtomicU64>,
}

impl MapLoader {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    /// Set a key of the store.
    pub(crate) fn set(&self, key: &[u8], value: &[u8]) {
        self.values
            .lock()
            .unwrap()
            .insert(key.to_vec(), Bytes::copy_from_slice(value));
    }

    /// How many keys were read from the store.
    pub(crate) fn reads(&self) -> u64 {
        self.reads.load(Ordering::Relaxed)
    }
}

impl KeyLoader for MapLoader {
    fn load<'a>(&'a self, key: &'a [u8]) -> BoxFuture<'a, Result<Option<Bytes>, SourceError>> {
        self.reads.fetch_add(1, Ordering::Relaxed);
        let value = self.values.lock().unwrap().get(key).cloned();
        Box::pin(std::future::ready(Ok(value)))
    }
}
