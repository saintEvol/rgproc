use bytes::Bytes;

use crate::cache::ChangeBatch;
use crate::cache::DataCursor;
use crate::cache::Entry;
use crate::cache::WriteReceipt;
use crate::cache::channel::refusal::Refusal;

/// What a host answers a request on the data channel.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum DataReply {
    /// The values of the keys read, in their order.
    Values(Vec<Option<Bytes>>),
    /// The receipt of a committed change.
    Written(WriteReceipt),
    /// One page of a snapshot.
    Page {
        cursor: DataCursor,
        entries: Vec<Entry>,
        more: bool,
    },
    /// The change batches after a cursor.
    Batches(Vec<ChangeBatch>),
    /// The cursor of the last committed change.
    Head(DataCursor),
    /// The snapshot the caller let go is not held for it any more.
    Released,
    /// The host did not do what was asked.
    Refused(Refusal),
}
