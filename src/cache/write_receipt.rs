use crate::cache::Commit;
use crate::cache::DataCursor;

/// What a source of a dataset answers a change with.
///
/// The receipt says where the change is in the history. That the source took it, and
/// that every process applied it, are two different things: the second is what
/// `wait_applied` is for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct WriteReceipt {
    /// The cursor the change is part of: the batch it is in ends there.
    pub cursor: DataCursor,
    /// Who took the change in.
    pub commit: Commit,
}
