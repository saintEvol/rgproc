use bytes::Bytes;

use crate::cache::DataCursor;

/// One key as a view holds it.
#[derive(Debug, Clone)]
pub(crate) struct TableEntry {
    pub(crate) value: Bytes,
    /// The end of the batch that last set the key, as far as the view knows. `None`
    /// when the key was taken in from behind the dataset and nothing said where it
    /// sits.
    pub(crate) cursor: Option<DataCursor>,
}
