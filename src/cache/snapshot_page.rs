use crate::cache::Entry;

/// How many entries one page of a snapshot holds at most.
pub const PAGE_ENTRIES: usize = 1024;

/// About how many bytes of keys and values one page of a snapshot holds at most. A
/// page holds one entry at least, however large: an entry is not split.
pub const PAGE_BYTES: usize = 1 << 20;

/// One page of a snapshot of a dataset, in key order.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SnapshotPage {
    /// The entries after the key the page was asked for.
    pub entries: Vec<Entry>,
    /// Whether entries follow after this page.
    pub more: bool,
}
