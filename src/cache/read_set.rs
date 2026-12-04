use bytes::Bytes;

use crate::cache::DataCursor;

/// The values of several keys of one view, read at one cursor.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadSet {
    /// One entry per key asked for, in that order.
    pub values: Vec<Option<Bytes>>,
    /// The cursor the view was applied to when they were read.
    pub cursor: Option<DataCursor>,
}
