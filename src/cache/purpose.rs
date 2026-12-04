//! What a request on the data channel is for, which says where it is posted and how
//! large its body may be.

use crate::cache::channel::DataRequest;

/// The largest body the data channel carries: a page of a snapshot, or an answer with
/// changes. A reply that would be larger is not made, and a request that would be
/// larger is not sent.
pub const MAX_MESSAGE_BYTES: usize = 64 << 20;

/// The largest change request. A change is answered again to every view that follows
/// the dataset, so one has to fit in one answer.
pub const MAX_CHANGE_BYTES: usize = 16 << 20;

/// The largest request that reads or follows the dataset: it carries keys and cursors,
/// not values.
pub const MAX_QUERY_BYTES: usize = 1 << 20;

/// The path a request that reads keys is posted to.
pub(crate) const PATH_READ: &str = "/v1/data/read";

/// The path a request that changes the dataset is posted to.
pub(crate) const PATH_WRITE: &str = "/v1/data/write";

/// The path a request that follows the dataset is posted to.
pub(crate) const PATH_SYNC: &str = "/v1/data/sync";

/// What a request on the data channel is for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Purpose {
    /// Reading keys, which a call of the application asked for.
    Read,
    /// Changing the dataset, which a call of the application asked for.
    Write,
    /// Keeping the view of a dataset current, which goes on in the background.
    Sync,
}

impl Purpose {
    /// What a request on the data channel is for.
    pub(crate) fn of(request: &DataRequest) -> Self {
        if request.changes() {
            Purpose::Write
        } else if matches!(request, DataRequest::Read { .. }) {
            Purpose::Read
        } else {
            Purpose::Sync
        }
    }

    /// The purpose requests are posted to `path` for, if it is one of the channel's.
    pub(crate) fn at_path(path: &str) -> Option<Self> {
        match path {
            PATH_READ => Some(Self::Read),
            PATH_WRITE => Some(Self::Write),
            PATH_SYNC => Some(Self::Sync),
            _ => None,
        }
    }

    /// Where a request of this purpose is posted. The host takes a body of a size
    /// that depends on where it is posted, before it knows what the request is.
    pub(crate) fn path(self) -> &'static str {
        match self {
            Self::Read => PATH_READ,
            Self::Write => PATH_WRITE,
            Self::Sync => PATH_SYNC,
        }
    }

    /// The largest body of a request of this purpose.
    pub(crate) fn request_bytes(self) -> usize {
        match self {
            Self::Write => MAX_CHANGE_BYTES,
            Self::Read | Self::Sync => MAX_QUERY_BYTES,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::MAX_CHANGE_BYTES;
    use super::MAX_QUERY_BYTES;
    use super::Purpose;

    #[test]
    fn each_purpose_has_its_path_and_its_bound() {
        for purpose in [Purpose::Read, Purpose::Write, Purpose::Sync] {
            assert_eq!(Purpose::at_path(purpose.path()), Some(purpose));
        }
        assert_eq!(Purpose::at_path("/v1/data"), None);
        // A change carries values, a reading carries keys and cursors. Both fit in
        // what the channel carries.
        assert_eq!(Purpose::Write.request_bytes(), MAX_CHANGE_BYTES);
        assert_eq!(Purpose::Read.request_bytes(), MAX_QUERY_BYTES);
        assert_eq!(Purpose::Sync.request_bytes(), MAX_QUERY_BYTES);
    }
}
