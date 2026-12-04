//! Changing a dataset that lives in the process: what a caller may do, what a
//! request sent again does, and where a conditional change finds its key.

use super::setup::local;

use std::sync::Arc;

use bytes::Bytes;
use rgproc::cache::Access;
use rgproc::cache::CacheError;
use rgproc::cache::CacheMode;
use rgproc::cache::CacheRuntime;
use rgproc::cache::Change;
use rgproc::cache::ChangeRequest;
use rgproc::cache::Commit;
use rgproc::cache::DataCursor;
use rgproc::cache::DatasetSource;

use crate::support::PersistentSource;

#[tokio::test]
async fn a_handle_that_may_only_read_cannot_change_the_dataset() {
    let runtime = CacheRuntime::new();
    let spec = local("example", "prices").access(Access::Read);
    let reader = runtime.attach(spec, None).await.unwrap();

    assert_eq!(
        reader.put(b"k", b"v".to_vec()).await,
        Err(CacheError::NotPermitted)
    );
    assert_eq!(reader.delete(b"k").await, Err(CacheError::NotPermitted));
    assert_eq!(reader.get(b"k").await.unwrap(), None);
}

#[tokio::test]
async fn a_request_sent_again_under_its_id_changes_nothing() {
    let runtime = CacheRuntime::new();
    let cache = runtime
        .attach(local("example", "prices"), None)
        .await
        .unwrap();

    let request = ChangeRequest::one(Change::put(b"k", Bytes::from_static(b"v")));
    let first = cache.submit(request.clone()).await.unwrap();
    let again = cache.submit(request).await.unwrap();

    assert_eq!(first, again);
    // One step was taken, not two.
    assert_eq!(cache.status().applied, Some(first.cursor));
}

#[tokio::test]
async fn a_conditional_change_conflicts_when_the_key_moved() {
    let runtime = CacheRuntime::new();
    let cache = runtime
        .attach(local("example", "prices"), None)
        .await
        .unwrap();
    let read = cache.get_many(&[b"k"]).await.unwrap();
    assert_eq!(read.values[0], None);
    let history = read.cursor.unwrap().history;

    // The caller saw no key, and asks to set it only while there is none.
    let set = cache
        .submit(ChangeRequest::one(Change::put_if(
            b"k",
            Bytes::from_static(b"first"),
            DataCursor::start_of(history),
        )))
        .await
        .unwrap();
    // Another caller replaced the key in the meantime.
    let stale = cache
        .submit(ChangeRequest::one(Change::put_if(
            b"k",
            Bytes::from_static(b"second"),
            DataCursor::start_of(history),
        )))
        .await;
    assert_eq!(stale, Err(CacheError::Conflict { found: set.cursor }));
    assert_eq!(
        cache.get(b"k").await.unwrap(),
        Some(Bytes::from_static(b"first"))
    );
}

#[tokio::test]
async fn a_change_a_persistent_backend_committed_says_so() {
    let runtime = CacheRuntime::new();
    let spec = local("example", "prices");
    let cache = runtime
        .attach(
            spec,
            Some(rgproc::cache::Source::Adapter(
                PersistentSource::new().shared(),
            )),
        )
        .await
        .unwrap();

    let receipt = cache.put(b"k", b"v".to_vec()).await.unwrap();
    assert_eq!(receipt.commit, Commit::Persistent);
    assert_eq!(cache.spec().mode, CacheMode::Local);
    assert_eq!(cache.get(b"k").await.unwrap().as_deref(), Some(&b"v"[..]));
}

#[tokio::test]
async fn the_cursor_of_a_key_is_what_a_conditional_change_expects_to_find_it_at() {
    let runtime = CacheRuntime::new();
    let cache = runtime
        .attach(local("example", "prices"), None)
        .await
        .unwrap();
    // Of a key the view knows nothing about, nothing is known.
    assert_eq!(cache.cursor_of(b"k").unwrap(), None);
    let never = DataCursor::start_of(cache.status().applied.unwrap().history);

    // A conditional change that expects the key where it is, is taken.
    let set = cache
        .submit(ChangeRequest::one(Change::put_if(
            b"k",
            b"v1".to_vec(),
            never,
        )))
        .await
        .unwrap();
    assert_eq!(cache.cursor_of(b"k").unwrap(), Some(set.cursor));

    // One that expects it somewhere else, at a cursor the key moved on from, is not.
    let moved_on = cache.put(b"k2", b"x".to_vec()).await.unwrap();
    assert_ne!(moved_on.cursor, set.cursor);
    assert_eq!(
        cache
            .submit(ChangeRequest::one(Change::put_if(
                b"k",
                b"v2".to_vec(),
                moved_on.cursor
            )))
            .await,
        Err(CacheError::Conflict { found: set.cursor })
    );
    assert_eq!(cache.get(b"k").await.unwrap().as_deref(), Some(&b"v1"[..]));

    // A read of several keys says at which cursor it read, and each key says where it
    // sits: a conditional change built from both is taken.
    let read = cache.get_many(&[b"k", b"k2"]).await.unwrap();
    assert_eq!(read.cursor, Some(moved_on.cursor));
    let removal = ChangeRequest::one(Change::delete_if(
        b"k2",
        cache
            .cursor_of(b"k2")
            .unwrap()
            .expect("the view knows where the key sits"),
    ));
    cache.submit(removal).await.unwrap();
    assert_eq!(cache.get(b"k2").await.unwrap(), None);
}

#[tokio::test]
async fn the_cursor_of_a_key_loaded_from_a_snapshot_is_where_the_key_sits() {
    // The dataset holds two keys, set one after the other, before the process attaches.
    let source = Arc::new(rgproc::cache::MemorySource::new());
    let first = DatasetSource::submit(
        source.as_ref(),
        ChangeRequest::one(Change::put(b"a", b"1".to_vec())),
    )
    .await
    .unwrap();
    DatasetSource::submit(
        source.as_ref(),
        ChangeRequest::one(Change::put(b"b", b"2".to_vec())),
    )
    .await
    .unwrap();
    let runtime = CacheRuntime::new();
    let cache = runtime
        .attach(
            local("example", "prices"),
            Some(rgproc::cache::Source::Memory(source)),
        )
        .await
        .unwrap();

    // A key of the view carries where it was last set, not where the view was loaded
    // to: a conditional change built from it finds the key where it expects it.
    assert_eq!(cache.cursor_of(b"a").unwrap(), Some(first.cursor));
    assert_ne!(cache.cursor_of(b"a").unwrap(), cache.status().applied);
    cache
        .submit(ChangeRequest::one(Change::put_if(
            b"a",
            b"again".to_vec(),
            cache.cursor_of(b"a").unwrap().unwrap(),
        )))
        .await
        .unwrap();
    assert_eq!(
        cache.get(b"a").await.unwrap().as_deref(),
        Some(&b"again"[..])
    );

    // A key the view filled from behind a dataset is one it cannot place: nothing said
    // where it sits.
    let store = PersistentSource::new().shared();
    DatasetSource::submit(
        store.as_ref(),
        ChangeRequest::one(Change::put(b"k", b"v".to_vec())),
    )
    .await
    .unwrap();
    let filled = runtime
        .attach(
            local("other", "prices"),
            Some(rgproc::cache::Source::Adapter(store)),
        )
        .await
        .unwrap();
    assert_eq!(filled.get(b"k").await.unwrap().as_deref(), Some(&b"v"[..]));
    assert_eq!(filled.cursor_of(b"k").unwrap(), None);
}

#[tokio::test]
async fn a_change_larger_than_the_data_channel_carries_is_not_committed() {
    let runtime = CacheRuntime::new();
    let cache = runtime
        .attach(local("example", "prices"), None)
        .await
        .unwrap();
    let before = cache.status().applied;

    // One value larger than any answer carries.
    assert_eq!(
        cache
            .put(b"large", vec![b'v'; rgproc::cache::MAX_CHANGE_BYTES + 1])
            .await,
        Err(CacheError::TooLarge)
    );
    // Several that are small, and together larger.
    assert_eq!(
        cache
            .write((0..10_000).map(|at| Change::put(format!("key-{at}"), vec![b'v'; 2_000])))
            .await,
        Err(CacheError::TooLarge)
    );
    // Nothing of them is in the dataset, and the view is as it was.
    assert_eq!(cache.status().applied, before);
    assert_eq!(cache.entries().unwrap(), Vec::new());
    assert_eq!(cache.status().phase, rgproc::cache::CachePhase::Ready);

    // More changes in one request than a host takes in at once, small as each is.
    assert_eq!(
        cache
            .write((0..=65_536).map(|_| Change::delete(b"absent")))
            .await,
        Err(CacheError::TooLarge)
    );
    assert_eq!(cache.status().applied, before);

    // One that fits is committed.
    let put = cache.put(b"fits", vec![b'v'; 1_000]).await.unwrap();
    assert_eq!(cache.status().applied, Some(put.cursor));
}
