use bytes::Bytes;

use crate::cache::DataCursor;

/// A key read from the last complete local view, with the cursor of that same view.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StaleRead {
    pub value: Option<Bytes>,
    pub cursor: DataCursor,
}
