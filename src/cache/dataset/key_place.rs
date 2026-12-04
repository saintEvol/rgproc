use std::sync::Arc;

use crate::cache::channel::RemoteDataset;

/// Where a key of a dataset is held: by this process, or by the holder of a name.
pub(super) enum KeyPlace {
    Here,
    There(Arc<RemoteDataset>),
}
