use crate::cache::DatasetSource;
use crate::cache::Snapshot;
use crate::cache::SourceError;
use crate::cache::table::TableState;
use crate::cache::table::Taken;

/// Read a whole snapshot into a view that is not installed anywhere yet.
///
/// Nothing in it can be read while it loads, and it is put in front of readers in one
/// step by whoever installs it. The cursor it is at is the one the snapshot was taken
/// at: what changed after that is read afterwards.
///
/// `Ok(None)` says the dataset does not fit `capacity`. Reading stops as soon as that
/// is seen, so a dataset many times the capacity is not staged whole.
pub(crate) async fn load_snapshot(
    source: &dyn DatasetSource,
    capacity: usize,
) -> Result<Option<TableState>, SourceError> {
    let snapshot = source.open_snapshot().await?;
    // However reading went, the source holds the snapshot for this caller no longer.
    let read = read_snapshot(snapshot.as_ref(), capacity, || true).await;
    snapshot.done().await;
    read
}

/// Read an open snapshot into a view that is not installed anywhere yet.
///
/// Reading ends with an error as soon as `wanted` says the view is not waited for any
/// more, so that nothing is read on for a dataset that is gone.
pub(crate) async fn read_snapshot(
    snapshot: &dyn Snapshot,
    capacity: usize,
    wanted: impl Fn() -> bool,
) -> Result<Option<TableState>, SourceError> {
    let cursor = snapshot.cursor();
    let mut state = TableState::new(capacity);
    state.adopt(cursor);
    let mut after = None;
    loop {
        if !wanted() {
            return Err(SourceError::Unavailable(
                "nobody waits for the view any more".to_owned(),
            ));
        }
        let page = snapshot.page(after.as_deref()).await?;
        let more = page.more;
        // Each page holds the keys after the last one of the page before. A snapshot
        // that does not go on is not read without end.
        if page
            .entries
            .first()
            .is_some_and(|first| Some(first.key.as_slice()) <= after.as_deref())
        {
            return Err(SourceError::Unavailable(
                "a page of the snapshot does not follow the one before".to_owned(),
            ));
        }
        after = page.entries.last().map(|entry| entry.key.clone());
        // A page that holds nothing says nothing about what follows: asking for it
        // again would be asking without end.
        if more && page.entries.is_empty() {
            return Err(SourceError::Unavailable(
                "a page of the snapshot holds nothing, and says more follow".to_owned(),
            ));
        }
        for entry in page.entries {
            // A fill is what puts a key into a state without a batch of its own.
            let key = entry.key.clone();
            match state.fill(&key, None, entry) {
                Taken::Yes => {}
                // Nothing of a snapshot changed since it was taken, so a key that is
                // not taken in is past the capacity.
                Taken::PastCapacity => return Ok(None),
                // The state is at the cursor of the snapshot, and each page is read
                // after the one before: this is a key the snapshot gives twice.
                Taken::No | Taken::Stale => {
                    return Err(SourceError::Unavailable(
                        "a page of the snapshot gives a key twice".to_owned(),
                    ));
                }
            }
        }
        if !more {
            return Ok(Some(state));
        }
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use futures::future::BoxFuture;

    use crate::cache::DataCursor;
    use crate::cache::Entry;
    use crate::cache::HistoryId;
    use crate::cache::Snapshot;
    use crate::cache::SnapshotPage;
    use crate::cache::SourceError;

    use crate::cache::letting::Letting;

    use super::load_snapshot;
    use super::read_snapshot;

    #[tokio::test]
    async fn a_snapshot_is_let_go_once_the_view_was_loaded_from_it_however_that_went() {
        // Read whole.
        let source = Letting::default();
        assert!(load_snapshot(&source, 1 << 20).await.unwrap().is_some());
        assert_eq!(source.released(), 1);
        // Not fitting the view.
        let source = Letting {
            bytes: 100,
            ..Letting::default()
        };
        assert!(load_snapshot(&source, 10).await.unwrap().is_none());
        assert_eq!(source.released(), 1);
        // Not read at all.
        let source = Letting {
            fault: Some("the store cannot be reached"),
            ..Letting::default()
        };
        assert!(matches!(
            load_snapshot(&source, 1 << 20).await,
            Err(SourceError::Unavailable(_))
        ));
        assert_eq!(source.released(), 1);
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Going {
        /// Every page holds the same two keys.
        Nowhere,
        /// Every page holds nothing, and says more follow.
        Nothing,
        /// Each page holds the key after the one asked for, up to `d`.
        On,
    }

    /// A snapshot that pages as `going` says.
    struct Paged(Going);

    impl Snapshot for Paged {
        fn cursor(&self) -> DataCursor {
            DataCursor::start_of(HistoryId::mint())
        }

        fn page<'a>(
            &'a self,
            after: Option<&'a [u8]>,
        ) -> BoxFuture<'a, Result<SnapshotPage, SourceError>> {
            let entry = |key: u8| Entry {
                key: vec![key],
                value: Bytes::new(),
                cursor: None,
            };
            let (entries, more) = match self.0 {
                Going::Nowhere => (vec![entry(b'a'), entry(b'b')], true),
                Going::Nothing => (Vec::new(), true),
                Going::On => {
                    let next = after.map_or(b'a', |key| key[0] + 1);
                    (vec![entry(next)], next < b'd')
                }
            };
            Box::pin(std::future::ready(Ok(SnapshotPage { entries, more })))
        }
    }

    #[tokio::test]
    async fn a_snapshot_whose_pages_go_on_is_read_whole() {
        let read = read_snapshot(&Paged(Going::On), 1 << 20, || true).await;
        let state = read.unwrap().unwrap();
        assert_eq!(state.entries().len(), 4);
    }

    #[tokio::test]
    async fn a_snapshot_whose_pages_do_not_go_on_is_not_read_without_end() {
        for going in [Going::Nowhere, Going::Nothing] {
            let read = read_snapshot(&Paged(going), 1 << 20, || true).await;
            assert!(
                matches!(read, Err(SourceError::Unavailable(_))),
                "{going:?}: a snapshot whose pages do not go on was read"
            );
        }
    }

    #[tokio::test]
    async fn a_snapshot_nobody_waits_for_is_not_read_on() {
        let read = read_snapshot(&Paged(Going::On), 1 << 20, || true).await;
        assert!(matches!(read, Ok(Some(_))), "what is waited for is read");
        let read = read_snapshot(&Paged(Going::On), 1 << 20, || false).await;
        assert!(matches!(read, Err(SourceError::Unavailable(_))));
    }

    #[tokio::test]
    async fn a_snapshot_past_the_capacity_is_not_staged_whole() {
        // Two keys of one byte each, and room for three: the second page does not fit.
        let read = read_snapshot(&Paged(Going::On), 3, || true).await;
        assert!(read.unwrap().is_none());
    }
}
