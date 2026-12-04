use bytes::Bytes;

/// One key as the memory source holds it.
#[derive(Debug, Clone)]
pub(crate) struct MemoryEntry {
    /// `None` when the key was removed: the source keeps where that happened, so that
    /// a conditional change can tell a removed key from one that never was.
    pub(crate) value: Option<Bytes>,
    /// The position of the change that last set the key.
    pub(crate) cursor: u64,
}
