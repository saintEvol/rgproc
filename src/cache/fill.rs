use std::sync::Arc;

use crate::cache::KeyLoader;

/// What fills a key that the view of a host does not hold.
#[derive(Clone)]
pub(crate) enum Fill {
    /// Nothing: the view is the whole of what this process commits.
    None,
    /// The key is read from the loader, and taken in as a conditional change of the
    /// source. One that arrives after the key changed is refused there.
    Loader(Arc<dyn KeyLoader>),
    /// The key is read from the source, which is a store behind the dataset, and is
    /// kept in this view only: reading a store does not change the dataset.
    Store,
}
