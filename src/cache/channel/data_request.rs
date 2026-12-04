use crate::cache::ChangeRequest;
use crate::cache::DataCursor;
use crate::cache::DatasetId;
use crate::cache::channel::holder::Holder;
use crate::cache::channel::snapshot_id::SnapshotId;

/// How long a caller of `Changes` waits for something to change before it takes an
/// empty answer.
pub(crate) const LONG_POLL_MS: u64 = 500;

/// How many keys one request reads or changes at most.
pub const MAX_KEYS: usize = 65_536;

/// One request on the data channel.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum DataRequest {
    /// Read keys.
    Read {
        dataset: DatasetId,
        /// A request that is read with more of them than are taken in at once is not
        /// read apart into them.
        #[serde(deserialize_with = "crate::cache::bounded::keys")]
        keys: Vec<Vec<u8>>,
        holder: Holder,
    },
    /// Commit a change request.
    Write {
        dataset: DatasetId,
        request: ChangeRequest,
        holder: Holder,
    },
    /// Read one page of a snapshot. The first page is asked for with no key after it.
    Snapshot {
        dataset: DatasetId,
        snapshot: SnapshotId,
        after: Option<Vec<u8>>,
        holder: Holder,
    },
    /// The changes after a cursor, waiting up to `wait_ms` for one.
    Changes {
        dataset: DatasetId,
        after: DataCursor,
        wait_ms: u64,
        holder: Holder,
    },
    /// The cursor of the last committed change.
    Head { dataset: DatasetId, holder: Holder },
    /// Let go of the snapshot the caller read, before it has read the last page of it.
    Release {
        dataset: DatasetId,
        snapshot: SnapshotId,
        holder: Holder,
    },
}

impl DataRequest {
    /// The holder the caller means to talk to.
    pub(crate) fn holder(&self) -> &Holder {
        match self {
            Self::Read { holder, .. }
            | Self::Write { holder, .. }
            | Self::Snapshot { holder, .. }
            | Self::Changes { holder, .. }
            | Self::Head { holder, .. }
            | Self::Release { holder, .. } => holder,
        }
    }

    /// The dataset the request is about.
    pub(crate) fn dataset(&self) -> &DatasetId {
        match self {
            Self::Read { dataset, .. }
            | Self::Write { dataset, .. }
            | Self::Snapshot { dataset, .. }
            | Self::Changes { dataset, .. }
            | Self::Head { dataset, .. }
            | Self::Release { dataset, .. } => dataset,
        }
    }

    /// Whether the request changes the dataset, which not every caller may.
    pub(crate) fn changes(&self) -> bool {
        matches!(self, Self::Write { .. })
    }

    /// The keys the request reads or changes, when it is about particular ones.
    pub(crate) fn keys(&self) -> Vec<&[u8]> {
        match self {
            Self::Read { keys, .. } => keys.iter().map(Vec::as_slice).collect(),
            Self::Write { request, .. } => {
                request.changes.iter().map(|change| change.key()).collect()
            }
            Self::Snapshot { .. }
            | Self::Changes { .. }
            | Self::Head { .. }
            | Self::Release { .. } => Vec::new(),
        }
    }
}
