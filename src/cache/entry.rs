use bytes::Bytes;

use crate::cache::DataCursor;

/// One key with its value, as a snapshot of a dataset carries it.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Entry {
    pub key: Vec<u8>,
    pub value: Bytes,
    /// Where the key was last set at, when the snapshot says so. It is what a
    /// conditional change expects to find the key at. `None` when the snapshot does
    /// not say, and it is encoded as that: nothing missing is taken as absent.
    pub cursor: Option<DataCursor>,
}
