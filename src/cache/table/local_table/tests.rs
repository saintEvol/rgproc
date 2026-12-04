//! The view of one dataset in this process: what it holds, what it says of itself,
//! and what is taken into it.

use bytes::Bytes;

use crate::cache::ChangeBatch;
use crate::cache::DataCursor;
use crate::cache::Entry;
use crate::cache::HistoryId;
use crate::cache::Operation;
use crate::cache::filled::Filled;

use super::LocalTable;

/// A view with room for `capacity` bytes, at the start of a history.
fn view(capacity: usize) -> (LocalTable, DataCursor) {
    let table = LocalTable::new(capacity);
    let start = DataCursor::start_of(HistoryId::mint());
    table.adopt(start);
    (table, start)
}

/// A key of one byte read from behind the dataset, with `value`.
fn read(value: &[u8]) -> Entry {
    Entry {
        key: b"k".to_vec(),
        value: Bytes::copy_from_slice(value),
        cursor: None,
    }
}

/// The batch that changes `key` to `value` right after `before`.
fn putting(before: DataCursor, key: &[u8], value: &[u8]) -> ChangeBatch {
    ChangeBatch {
        after: DataCursor::new(before.history, before.position + 1),
        before,
        changes: vec![Operation::Put {
            key: key.to_vec(),
            value: Bytes::copy_from_slice(value),
        }],
    }
}

#[test]
fn nothing_is_applied_to_or_said_of_a_view_that_was_replaced_meanwhile() {
    let (table, start) = view(16);
    let view = table.generation();

    // The view that was: the batch is applied, and where it stands is said.
    assert_eq!(
        table.apply_as(&putting(start, b"k", b"v"), view),
        Ok(Some(true))
    );
    let mut said = None;
    assert!(table.refresh_as(view, |fits| said = Some(fits)));
    assert_eq!(said, Some(true));

    // The view was replaced whole: nothing is applied to the one that is now for
    // the one that was, and nothing is said of it either. The batch would follow
    // the view that is now, so applying it would show.
    let next = DataCursor::new(start.history, start.position + 1);
    table.adopt(next);
    assert_eq!(table.apply_as(&putting(next, b"k", b"w"), view), Ok(None));
    let mut said = None;
    assert!(!table.refresh_as(view, |fits| said = Some(fits)));
    assert_eq!(said, None, "nothing was said of the view that is now");
    assert_eq!(table.get(b"k"), None, "nothing was applied to it");

    // Known as it is now, it is applied to and spoken of.
    let now = table.generation();
    let after = table.applied().unwrap();
    assert_eq!(
        table.apply_as(&putting(after, b"k", b"v"), now),
        Ok(Some(true))
    );
    assert!(table.refresh_as(now, |_| {}));

    // Nor is a view that is not the one named cleared: a view is taken away only
    // as the one it was said to be.
    assert!(!table.clear(Some(view), || {}));
    assert_eq!(table.get(b"k").as_deref(), Some(&b"v"[..]));
    assert!(table.clear(Some(now), || {}));
    assert_eq!(table.get(b"k"), None);
}

#[test]
fn a_key_taken_in_is_answered_with_what_the_view_holds_of_it() {
    let (table, _) = view(16);
    let generation = table.fill_begun();
    assert!(matches!(
        table.fill_here(b"k", None, Some(read(b"v")), generation),
        Filled::Held(Some(value)) if value == b"v"[..]
    ));
}

#[test]
fn a_key_the_view_set_since_the_fill_began_is_answered_as_the_view_holds_it() {
    let (table, start) = view(16);
    let generation = table.fill_begun();
    // The fill read the key from behind the dataset, and the view set it after.
    table
        .apply_as(&putting(start, b"k", b"new"), table.generation())
        .unwrap();
    assert!(matches!(
        table.fill_here(b"k", None, Some(read(b"old")), generation),
        Filled::Held(Some(value)) if value == b"new"[..]
    ));
}

#[test]
fn a_key_the_view_removed_since_the_fill_began_is_not_brought_back() {
    let (table, start) = view(16);
    table
        .apply_as(&putting(start, b"k", b"v"), table.generation())
        .unwrap();
    let after = DataCursor::new(start.history, start.position + 1);
    let removed = ChangeBatch {
        after: DataCursor::new(start.history, start.position + 2),
        before: after,
        changes: vec![Operation::Delete { key: b"k".to_vec() }],
    };
    let generation = table.fill_begun();
    table.apply_as(&removed, table.generation()).unwrap();
    // The answer is that the view holds nothing of the key, and not a miss.
    assert!(matches!(
        table.fill_here(b"k", None, Some(read(b"old")), generation),
        Filled::Held(None)
    ));
    assert_eq!(table.get(b"k"), None);
}

#[test]
fn a_view_that_started_over_under_a_fill_takes_nothing_in_and_says_so() {
    let (table, _) = view(16);
    let generation = table.fill_begun();
    table.clear(None, || {});
    assert!(matches!(
        table.fill_here(b"k", None, Some(read(b"v")), generation),
        Filled::Again
    ));
    assert_eq!(table.get(b"k"), None);
    // Nor one that was loaded again whole.
    let (table, _) = view(16);
    let generation = table.fill_begun();
    let at = table.applied().expect("the view is at a cursor");
    table.adopt(DataCursor::new(at.history, at.position + 1));
    assert!(matches!(
        table.fill_here(b"k", None, Some(read(b"v")), generation),
        Filled::Again
    ));
}

#[test]
fn a_key_that_would_take_the_view_past_its_capacity_is_refused_as_such() {
    let (table, _) = view(2);
    let generation = table.fill_begun();
    assert!(matches!(
        table.fill_here(b"k", None, Some(read(b"vvv")), generation),
        Filled::Failed(error) if error == crate::cache::CacheError::Capacity
    ));
    assert_eq!(table.get(b"k"), None);
}

#[test]
fn the_view_says_which_view_its_values_were_read_of_and_what_it_took_in() {
    let (table, start) = view(16);
    let at_start = table.generation();
    let (read, from) = table.get_many(&[b"k"]);
    assert_eq!(from, at_start);
    assert_eq!((read.values, read.cursor), (vec![None], Some(start)));
    assert!(table.took_in(&start));
    assert!(!table.took_in(&DataCursor::new(start.history, 1)));
    assert!(!table.took_in(&DataCursor::start_of(HistoryId::mint())));

    table
        .apply_as(&putting(start, b"k", b"v"), table.generation())
        .unwrap();
    let (read, from) = table.get_many(&[b"k"]);
    assert_eq!(from, at_start, "a change does not start the view over");
    assert_eq!(read.cursor, Some(DataCursor::new(start.history, 1)));
    assert!(table.took_in(&start));
    assert!(table.took_in(&DataCursor::new(start.history, 1)));

    table.clear(None, || {});
    let (_, from) = table.get_many(&[b"k"]);
    assert_ne!(from, at_start, "a view that was taken away is another one");
    assert!(!table.took_in(&start));
}

#[test]
fn what_the_view_reached_is_said_with_the_moment_it_reached_it() {
    let (table, start) = view(16);
    let (cursor, then) = table.reached().expect("a view at a cursor reached it");
    assert_eq!(cursor, start);
    assert_eq!(Some(cursor), table.applied());
    table
        .apply_as(&putting(start, b"k", b"v"), table.generation())
        .unwrap();
    let (cursor, later) = table.reached().expect("the view is at a cursor");
    assert_eq!(cursor, DataCursor::new(start.history, 1));
    assert!(later >= then);
    table.clear(None, || {});
    assert_eq!(table.reached(), None);
}
