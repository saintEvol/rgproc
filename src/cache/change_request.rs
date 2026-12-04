use crate::cache::Change;
use crate::cache::MAX_CHANGE_BYTES;
use crate::cache::RequestId;
use crate::cache::channel::MAX_KEYS;

/// The bytes a request takes on the data channel beyond its changes, at most: its id,
/// and the names of its two fields.
const REQUEST_WIRE_BYTES: usize = 64;

/// A request to change a dataset, as one atomic step.
///
/// Every change in it applies or none does. The request keeps its id while it is
/// retried, so the source of the dataset answers a retry with the receipt of the
/// first application.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ChangeRequest {
    pub id: RequestId,
    /// The changes, all of one transaction when there are several. A request that is
    /// read with more of them than are taken in at once is not read apart into them.
    #[serde(deserialize_with = "crate::cache::bounded::changes")]
    pub changes: Vec<Change>,
}

impl ChangeRequest {
    /// A request of one change, under a fresh id.
    pub fn one(change: Change) -> Self {
        Self {
            id: RequestId::mint(),
            changes: vec![change],
        }
    }

    /// A request of the changes, under a fresh id.
    pub fn transaction(changes: impl IntoIterator<Item = Change>) -> Self {
        Self {
            id: RequestId::mint(),
            changes: changes.into_iter().collect(),
        }
    }

    /// The bytes of the keys and the values of the request, which it takes on the data
    /// channel at least.
    pub(crate) fn payload_bytes(&self) -> usize {
        self.changes
            .iter()
            .map(|change| change.payload_bytes())
            .sum::<usize>()
    }

    /// Whether the request is larger than the data channel carries: it has more
    /// changes than are taken in at once, or it is larger than [`MAX_CHANGE_BYTES`].
    ///
    /// Such a request is not committed, wherever it is made: every view that follows
    /// the dataset would have to be answered it again. A request is encoded to say
    /// this only where its keys and values alone come short of the bound and its
    /// upper bound goes past it: one that is clearly past it is not encoded at all.
    pub(crate) fn larger_than_carried(&self) -> bool {
        self.changes.len() > MAX_KEYS
            || (self.wire_bytes() > MAX_CHANGE_BYTES
                && (self.payload_bytes() > MAX_CHANGE_BYTES
                    || self.encoded_len() > MAX_CHANGE_BYTES))
    }

    /// An upper bound of the bytes the request takes on the data channel, as
    /// [`Change::wire_bytes`] says of each of its changes. Nothing is encoded to say
    /// it, so it is said of every request at no cost.
    pub(crate) fn wire_bytes(&self) -> usize {
        self.changes
            .iter()
            .map(|change| change.wire_bytes())
            .sum::<usize>()
            .saturating_add(REQUEST_WIRE_BYTES)
    }

    /// How many bytes the request takes on the data channel, exactly.
    pub(crate) fn encoded_len(&self) -> usize {
        // Nothing in a request can fail to be encoded. Were it to, the request is not
        // one the channel carries.
        rmp_serde::to_vec_named(self).map_or(usize::MAX, |body| body.len())
    }
}
