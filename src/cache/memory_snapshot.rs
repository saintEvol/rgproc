use std::collections::BTreeMap;
use std::collections::Bound;
use std::sync::Arc;

use futures::future::BoxFuture;

use crate::cache::DataCursor;
use crate::cache::Entry;
use crate::cache::PAGE_BYTES;
use crate::cache::PAGE_ENTRIES;
use crate::cache::Snapshot;
use crate::cache::SnapshotPage;
use crate::cache::SourceError;

/// A full view of the memory source, taken at one cursor.
///
/// It is a copy, so the pages all come from the same state however the source changes
/// in the meantime.
#[derive(Debug, Clone)]
pub struct MemorySnapshot {
    cursor: DataCursor,
    entries: Arc<BTreeMap<Vec<u8>, Entry>>,
}

impl MemorySnapshot {
    pub(crate) fn new(cursor: DataCursor, entries: BTreeMap<Vec<u8>, Entry>) -> Self {
        Self {
            cursor,
            entries: Arc::new(entries),
        }
    }

    /// The keys and values of the snapshot.
    pub fn entries(&self) -> Vec<Entry> {
        self.entries.values().cloned().collect()
    }
}

/// The keys of a snapshot from one point on, in key order.
type Rest<'a> = std::collections::btree_map::Range<'a, Vec<u8>, Entry>;

impl Snapshot for MemorySnapshot {
    fn cursor(&self) -> DataCursor {
        self.cursor
    }

    fn page<'a>(
        &'a self,
        after: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<SnapshotPage, SourceError>> {
        let (entries, more) = {
            let rest: Rest = match after {
                Some(key) => self
                    .entries
                    .range((Bound::Excluded(key.to_vec()), Bound::Unbounded)),
                None => self.entries.range::<Vec<u8>, _>(..),
            };
            page_of(rest)
        };
        Box::pin(std::future::ready(Ok(SnapshotPage { entries, more })))
    }
}

/// The entries of a snapshot from one point on that make one page, and whether entries
/// follow after them.
///
/// A page holds so many entries, or about so many bytes, and one entry at least.
fn page_of(rest: Rest<'_>) -> (Vec<Entry>, bool) {
    let mut entries: Vec<Entry> = Vec::new();
    let mut bytes = 0;
    for (_, entry) in rest.take(PAGE_ENTRIES + 1) {
        bytes += entry.key.len() + entry.value.len();
        if entries.len() >= PAGE_ENTRIES || (bytes > PAGE_BYTES && !entries.is_empty()) {
            // This entry is beyond the page, so entries follow after it.
            return (entries, true);
        }
        entries.push(entry.clone());
    }
    (entries, false)
}
