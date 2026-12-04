use std::collections::HashMap;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

use bytes::Bytes;
use futures::future::BoxFuture;
use tokio::sync::watch;

use rgproc::cache::KeyLoader;
use rgproc::cache::SourceError;

use crate::support::cache::gate::Gate;

/// A loader whose reads take as long as the test wants them to.
///
/// A read waits until the gate opens, which is how a test makes a fill arrive after
/// something else happened to its key.
pub(crate) struct GatedLoader {
    values: HashMap<Vec<u8>, Bytes>,
    open: watch::Receiver<bool>,
    begun: watch::Sender<u64>,
    /// Whether the next read fails, once the gate lets it through.
    refuses: AtomicBool,
}

impl GatedLoader {
    /// The loader over `values`, and the gate its reads wait for.
    pub(crate) fn new(values: impl IntoIterator<Item = (Vec<u8>, Bytes)>) -> (Self, Gate) {
        let (opened, open) = watch::channel(false);
        let (begun, entered) = watch::channel(0);
        (
            Self {
                values: values.into_iter().collect(),
                open,
                begun,
                refuses: AtomicBool::new(false),
            },
            Gate { opened, entered },
        )
    }
}

impl GatedLoader {
    /// Make the next read fail, as a layer that cannot be reached is: once the gate
    /// lets it through.
    pub(crate) fn refuse_next_read(&self) {
        self.refuses.store(true, Ordering::Relaxed);
    }
}

impl KeyLoader for GatedLoader {
    fn load<'a>(&'a self, key: &'a [u8]) -> BoxFuture<'a, Result<Option<Bytes>, SourceError>> {
        Box::pin(async move {
            self.begun.send_modify(|begun| *begun += 1);
            let mut open = self.open.clone();
            // The value is taken as it is when the read gets through, as a store that
            // is read later sees a later state.
            open.wait_for(|open| *open).await.unwrap();
            if self.refuses.swap(false, Ordering::Relaxed) {
                return Err(SourceError::Unavailable(
                    "the layer behind the dataset cannot be reached".to_owned(),
                ));
            }
            Ok(self.values.get(key).cloned())
        })
    }
}
