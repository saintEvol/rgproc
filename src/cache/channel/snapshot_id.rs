use uuid::Uuid;

/// The identity of one snapshot a caller is reading, minted by the caller.
///
/// The host pins the snapshot under it, so that every page comes from the same state.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub(crate) struct SnapshotId(Uuid);

impl SnapshotId {
    pub(crate) fn mint() -> Self {
        Self(Uuid::new_v4())
    }
}
