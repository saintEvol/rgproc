use crate::cache::DataCursor;
use crate::cache::Operation;

/// The changes one committed step of a dataset made, between two cursors.
///
/// The changes of one transaction are in one batch. A receiver that is applied to
/// `before` applies the whole batch and is then applied to `after`; a batch it already
/// has changes nothing; a batch whose `before` lies ahead of it belongs to a step it
/// missed.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ChangeBatch {
    pub before: DataCursor,
    pub after: DataCursor,
    pub changes: Vec<Operation>,
}

/// The bytes a batch takes on the data channel beyond its changes, at most: the two
/// cursors, the names of its three fields, and what says how many changes follow.
const WIRE_BYTES: usize = 192;

impl ChangeBatch {
    /// An upper bound of the bytes the batch takes on the data channel, which encodes
    /// it with its field names.
    ///
    /// Never less than what is encoded: an answer with changes is bounded by it, and a
    /// test holds it to that.
    pub(crate) fn wire_bytes(&self) -> usize {
        self.changes
            .iter()
            .map(|operation| operation.wire_bytes())
            .sum::<usize>()
            .saturating_add(WIRE_BYTES)
    }
}
