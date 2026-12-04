//! The memory source: what it commits, what it answers, and what it keeps.

use rgproc::cache::Change;
use rgproc::cache::ChangeRequest;
use rgproc::cache::Commit;
use rgproc::cache::DataCursor;
use rgproc::cache::DatasetSource;
use rgproc::cache::MemorySource;
use rgproc::cache::PAGE_ENTRIES;
use rgproc::cache::Snapshot;
use rgproc::cache::SourceError;

fn put(key: &[u8], value: &[u8]) -> Change {
    Change::put(key.to_vec(), bytes::Bytes::copy_from_slice(value))
}

#[test]
fn a_change_is_committed_once_and_a_retry_gets_the_receipt_of_the_first() {
    let source = MemorySource::new();
    let request = ChangeRequest::one(put(b"k", b"v"));
    let first = source.submit(&request).unwrap();

    let again = source.submit(&request).unwrap();

    assert_eq!(first, again);
    assert_eq!(first.commit, Commit::Cache);
    assert_eq!(source.head().unwrap(), first.cursor);
    assert_eq!(source.load(b"k").unwrap().as_deref(), Some(&b"v"[..]));
}

#[test]
fn a_conditional_change_applies_only_where_its_key_is() {
    let source = MemorySource::new();
    let history = source.head().unwrap().history;
    let untouched = DataCursor::start_of(history);

    // The key was never changed: a change that expects that takes it.
    let taken = source
        .submit(&ChangeRequest::one(Change::put_if(
            b"k",
            bytes::Bytes::new(),
            untouched,
        )))
        .unwrap();
    assert_eq!(taken.cursor.position, 1);

    // The key is at the end of the first change now. A change that expects the start
    // is refused, and says where the key is.
    let refused = source.submit(&ChangeRequest::one(Change::put_if(
        b"k",
        bytes::Bytes::new(),
        untouched,
    )));
    assert_eq!(
        refused,
        Err(SourceError::Conflict {
            found: taken.cursor
        })
    );
    assert_eq!(source.head().unwrap(), taken.cursor);

    // Removing a key moves it too: a removed key is not a key that never was.
    let removed = source
        .submit(&ChangeRequest::one(Change::delete_if(b"k", taken.cursor)))
        .unwrap();
    assert_eq!(source.load(b"k").unwrap(), None);
    assert!(matches!(
        source.submit(&ChangeRequest::one(Change::delete_if(b"k", taken.cursor))),
        Err(SourceError::Conflict { found }) if found == removed.cursor
    ));
}

#[test]
fn a_request_of_several_changes_is_one_batch_and_none_applies_when_one_cannot() {
    let source = MemorySource::new();
    let history = source.head().unwrap().history;
    let untouched = DataCursor::start_of(history);
    source.submit(&ChangeRequest::one(put(b"b", b"1"))).unwrap();

    // The change of `b` expects a key that was never changed, and `b` was.
    let refused = source.submit(&ChangeRequest::transaction([
        Change::put(b"a", bytes::Bytes::new()),
        Change::put_if(b"b", bytes::Bytes::new(), untouched),
    ]));
    assert!(matches!(refused, Err(SourceError::Conflict { .. })));
    assert_eq!(source.load(b"a").unwrap(), None);
    assert_eq!(source.load(b"b").unwrap().as_deref(), Some(&b"1"[..]));

    let taken = source
        .submit(&ChangeRequest::transaction([
            Change::put(b"a", bytes::Bytes::from_static(b"2")),
            Change::put(b"b", bytes::Bytes::from_static(b"3")),
            Change::delete(b"c"),
        ]))
        .unwrap();
    let batches = source.changes_after(DataCursor::start_of(history)).unwrap();
    assert_eq!(batches.len(), 2);
    assert_eq!(batches[1].changes.len(), 3);
    assert_eq!(batches[1].after, taken.cursor);
}

#[tokio::test]
async fn the_changes_after_a_cursor_are_in_order_and_a_cursor_behind_the_window_is_refused() {
    let source = MemorySource::with_window(3);
    let history = source.head().unwrap().history;
    for at in 1..=5u8 {
        source
            .submit(&ChangeRequest::one(put(&[at], &[at])))
            .unwrap();
    }
    let head = source.head().unwrap();
    assert_eq!(head.position, 5);

    // The last three batches are kept: the cursor at 2 is the oldest that continues.
    let batches = source.changes_after(DataCursor::new(history, 2)).unwrap();
    assert_eq!(
        batches
            .iter()
            .map(|batch| batch.after.position)
            .collect::<Vec<_>>(),
        vec![3, 4, 5]
    );
    // A view at the head has nothing more to read.
    assert!(source.changes_after(head).unwrap().is_empty());
    // The cursor at 1 is behind what is kept.
    assert_eq!(
        source.changes_after(DataCursor::new(history, 1)),
        Err(SourceError::Compacted {
            earliest: DataCursor::new(history, 2)
        })
    );
    // A cursor of another history says nothing about this one.
    let elsewhere = DataCursor::start_of(rgproc::cache::HistoryId::mint());
    assert_eq!(
        source.changes_after(elsewhere),
        Err(SourceError::HistoryChanged {
            left: elsewhere.history
        })
    );
}

#[tokio::test]
async fn a_snapshot_is_one_state_however_the_source_changes_while_it_is_read() {
    let source = MemorySource::new();
    for at in 0..(PAGE_ENTRIES + 700) {
        let key = format!("key-{at:06}");
        source
            .submit(&ChangeRequest::one(put(key.as_bytes(), key.as_bytes())))
            .unwrap();
    }
    let snapshot = source.open_snapshot().unwrap();
    let cursor = snapshot.cursor();

    // The source moves on while the snapshot is read.
    source
        .submit(&ChangeRequest::one(put(b"key-000000", b"changed")))
        .unwrap();
    source
        .submit(&ChangeRequest::one(put(b"zzz-new", b"new")))
        .unwrap();

    let mut read = Vec::new();
    let mut after = None;
    loop {
        let page = snapshot.page(after.as_deref()).await.unwrap();
        let more = page.more;
        after = page.entries.last().map(|entry| entry.key.clone());
        read.extend(page.entries);
        if !more {
            break;
        }
    }

    assert_eq!(snapshot.cursor(), cursor);
    assert_eq!(read.len(), PAGE_ENTRIES + 700);
    assert!(read.windows(2).all(|pair| pair[0].key < pair[1].key));
    assert_eq!(read[0].value.as_ref(), &b"key-000000"[..]);
    assert!(read.iter().all(|entry| entry.key != b"zzz-new"));
}

#[test]
fn a_source_that_starts_over_is_of_another_history() {
    let source = MemorySource::new();
    source.submit(&ChangeRequest::one(put(b"k", b"v"))).unwrap();
    let before = source.head().unwrap();

    source.reinitialize();

    let after = source.head().unwrap();
    assert_ne!(before.history, after.history);
    assert_eq!(after.position, 0);
    assert_eq!(source.load(b"k").unwrap(), None);
    assert!(matches!(
        source.changes_after(before),
        Err(SourceError::HistoryChanged { .. })
    ));
}

#[test]
fn a_source_says_when_it_changed() {
    let source = MemorySource::new();
    let mut committed =
        DatasetSource::changes_committed(&source).expect("a memory source says when it changes");
    // Where the source is now is seen first. Nothing changed after that.
    assert_eq!(*committed.borrow_and_update(), 0);
    assert!(committed.has_changed().is_ok_and(|changed| !changed));

    let request = ChangeRequest::one(put(b"k", b"v"));
    source.submit(&request).unwrap();
    assert!(committed.has_changed().is_ok_and(|changed| changed));
    assert_eq!(*committed.borrow_and_update(), 1);

    // A request that comes again under its id changes nothing, and says nothing.
    source.submit(&request).unwrap();
    assert!(committed.has_changed().is_ok_and(|changed| !changed));

    // Starting over is a change too, of another history.
    source.reinitialize();
    assert!(committed.has_changed().is_ok_and(|changed| changed));
}

#[test]
fn a_request_sent_again_after_its_batch_is_gone_changes_nothing() {
    let source = MemorySource::with_window(4);
    let request = ChangeRequest::one(put(b"k", b"first"));
    let first = source.submit(&request).unwrap();

    // More batches pass than the source keeps, and the key is set to something else on
    // the way.
    for at in 0..8 {
        let later = format!("later-{at}");
        source
            .submit(&ChangeRequest::one(put(b"k", later.as_bytes())))
            .unwrap();
    }
    // The batch of the first request is gone, as a view that asks for it learns.
    let from = DataCursor::start_of(first.cursor.history);
    assert!(matches!(
        source.changes_after(from),
        Err(SourceError::Compacted { .. })
    ));

    // Its receipt is not: the request that comes again changes nothing.
    assert_eq!(source.submit(&request).unwrap(), first);
    assert_eq!(source.load(b"k").unwrap().as_deref(), Some(&b"later-7"[..]));
}

#[test]
fn a_request_the_data_channel_could_not_carry_is_not_committed() {
    let source = MemorySource::new();
    // One value larger than any answer carries.
    let large = vec![b'v'; rgproc::cache::MAX_CHANGE_BYTES + 1];
    assert_eq!(
        source.submit(&ChangeRequest::one(put(b"large", &large))),
        Err(SourceError::TooLarge)
    );
    // More changes in one request than are taken in at once, small as each is.
    let many = (0..=65_536).map(|_| Change::delete(b"absent"));
    assert_eq!(
        source.submit(&ChangeRequest::transaction(many)),
        Err(SourceError::TooLarge)
    );
    // Nothing of them is in the dataset.
    assert_eq!(source.head().unwrap().position, 0);
    assert_eq!(source.load(b"large").unwrap(), None);
}
