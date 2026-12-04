//! A view that fills itself, one key at a time, from a store behind the dataset.

use super::setup::local;

use std::sync::Arc;

use bytes::Bytes;
use rgproc::cache::CacheError;
use rgproc::cache::CachePhase;
use rgproc::cache::CacheRuntime;
use rgproc::cache::Change;
use rgproc::cache::ChangeRequest;
use rgproc::cache::DatasetId;
use rgproc::cache::DatasetSource;
use rgproc::cache::DatasetSpec;
use rgproc::cache::Encoding;
use rgproc::cache::Interrupt;

use crate::support::Fault;
use crate::support::PersistentSource;
use crate::support::SlowKeyStore;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_fill_from_the_store_that_arrives_after_its_key_was_removed_does_not_bring_it_back() {
    let (store, mut gate) = SlowKeyStore::new();
    // The store holds the key. The view does not, and knows nothing of it.
    store.commit(Change::put(b"k", Bytes::from_static(b"old")));
    let runtime = CacheRuntime::new();
    let cache = runtime
        .attach(
            local("example", "prices"),
            Some(rgproc::cache::Source::Adapter(Arc::new(store))),
        )
        .await
        .unwrap();

    // A read of the key begins: the store is asked, and takes its time.
    let reading = tokio::spawn({
        let cache = cache.clone();
        async move { cache.get(b"k").await }
    });
    gate.reads_begun(1).await;

    // The key is removed meanwhile, and the view takes that in.
    cache.delete(b"k").await.unwrap();
    assert_eq!(cache.status().phase, CachePhase::Ready);

    // The read gets through with what the store had before. The key is not brought
    // back: the view as it is now is the answer.
    gate.open();
    assert_eq!(reading.await.unwrap().unwrap(), None);
    assert_eq!(cache.get(b"k").await.unwrap(), None);
    assert!(cache.entries().unwrap().is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_fill_from_the_store_that_arrives_after_its_key_was_set_does_not_overwrite_it() {
    let (store, mut gate) = SlowKeyStore::new();
    store.commit(Change::put(b"k", Bytes::from_static(b"old")));
    let runtime = CacheRuntime::new();
    let cache = runtime
        .attach(
            local("example", "prices"),
            Some(rgproc::cache::Source::Adapter(Arc::new(store))),
        )
        .await
        .unwrap();
    let reading = tokio::spawn({
        let cache = cache.clone();
        async move { cache.get(b"k").await }
    });
    gate.reads_begun(1).await;

    // The key is set to something else meanwhile.
    let set = cache.put(b"k", b"new".to_vec()).await.unwrap();
    gate.open();

    assert_eq!(
        reading.await.unwrap().unwrap().as_deref(),
        Some(&b"new"[..])
    );
    let read = cache.get(b"k").await.unwrap();
    assert_eq!(read.as_deref(), Some(&b"new"[..]));
    assert_eq!(cache.cursor_of(b"k").unwrap(), Some(set.cursor));
}

#[tokio::test]
async fn a_view_that_fills_itself_from_a_store_does_not_grow_past_its_capacity() {
    let store = PersistentSource::new().shared();
    for at in 0..3 {
        DatasetSource::submit(
            store.as_ref(),
            ChangeRequest::one(Change::put(format!("k{at}"), vec![b'v'; 10])),
        )
        .await
        .unwrap();
    }
    let runtime = CacheRuntime::new();
    // The view keeps 24 decoded bytes: two keys of this dataset, each two bytes of
    // key and ten of value.
    let cache = runtime
        .attach(
            DatasetSpec::local(
                DatasetId::new("example", "prices").unwrap(),
                Encoding::parse("text").unwrap(),
                24,
            ),
            Some(rgproc::cache::Source::Adapter(store)),
        )
        .await
        .unwrap();

    assert_eq!(cache.get(b"k0").await.unwrap().unwrap().len(), 10);
    assert_eq!(cache.get(b"k1").await.unwrap().unwrap().len(), 10);
    // The third key does not fit. The read says so, and the view keeps what it holds.
    assert_eq!(cache.get(b"k2").await, Err(CacheError::Capacity));
    let status = cache.status();
    assert_eq!(status.phase, CachePhase::Ready);
    assert_eq!(status.bytes, 24);
    assert_eq!(cache.get(b"k0").await.unwrap().unwrap().len(), 10);

    // A key removed makes room. What did not fit before is read then.
    cache.delete(b"k0").await.unwrap();
    assert_eq!(cache.get(b"k2").await.unwrap().unwrap().len(), 10);
    assert_eq!(cache.get(b"k0").await.unwrap(), None);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_fill_that_was_under_way_when_the_view_started_over_is_not_taken_in() {
    let (store, mut gate) = SlowKeyStore::new();
    let store = Arc::new(store);
    let behind: Arc<dyn DatasetSource> = store.clone();
    store.commit(Change::put(b"k", Bytes::from_static(b"old")));
    let runtime = CacheRuntime::new();
    let cache = runtime
        .attach(
            local("example", "prices"),
            Some(rgproc::cache::Source::Adapter(behind)),
        )
        .await
        .unwrap();

    // A read of the key begins, and the store takes its time.
    let reading = tokio::spawn({
        let cache = cache.clone();
        async move { cache.get(b"k").await }
    });
    gate.reads_begun(1).await;

    // The key is removed. The store says its changes are no longer kept, so the view
    // cannot take the removal in: it starts over at where the store is, which is past
    // the removal, while the read is still under way.
    store.arm(Fault::BehindOnce);
    cache.delete(b"k").await.unwrap();
    assert_eq!(
        cache.status().phase,
        CachePhase::Interrupted(Interrupt::Behind)
    );
    cache.put(b"x", b"1".to_vec()).await.unwrap();
    assert_eq!(cache.status().phase, CachePhase::Ready);

    // The read gets through with what the store had before the removal. It does not
    // bring the key into the view that started since.
    gate.open();
    assert_eq!(reading.await.unwrap().unwrap(), None);
    assert_eq!(cache.get(b"k").await.unwrap(), None);
    // The view holds what it was given since it started over, and nothing of before.
    let held: Vec<Vec<u8>> = cache
        .entries()
        .unwrap()
        .into_iter()
        .map(|entry| entry.key)
        .collect();
    assert_eq!(held, vec![b"x".to_vec()]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_key_is_not_filled_for_a_view_that_was_taken_meanwhile() {
    let (store, mut gate) = SlowKeyStore::new();
    store.commit(Change::put(b"k", Bytes::from_static(b"old")));
    let store = Arc::new(store);
    let behind: Arc<dyn DatasetSource> = store.clone();
    let runtime = CacheRuntime::new();
    let cache = runtime
        .attach(
            local("example", "prices"),
            Some(rgproc::cache::Source::Adapter(behind)),
        )
        .await
        .unwrap();

    // A read of the key begins: the store is asked, and holds its answer.
    let reading = tokio::spawn({
        let cache = cache.clone();
        async move { cache.get(b"k").await }
    });
    gate.reads_begun(1).await;

    // Meanwhile the source no longer lets this process read the dataset, and the view
    // is taken away.
    store.arm(Fault::RefuseReadingOnce);
    cache.put(b"other", b"v".to_vec()).await.unwrap();
    assert_eq!(
        cache.status().phase,
        CachePhase::Interrupted(Interrupt::NotPermitted)
    );

    // The answer of the store arrives for a view that is gone. It is taken into no
    // view, and answered from neither: the read is made again, for the view that is
    // then, which is loaded again now that the source lets it.
    gate.open();
    assert_eq!(
        reading.await.unwrap().unwrap().as_deref(),
        Some(&b"old"[..])
    );
    assert_eq!(cache.status().phase, CachePhase::Ready);
    assert_eq!(cache.status().applied, store.head().await.ok());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_fill_that_fails_for_a_view_that_was_taken_meanwhile_says_why_the_view_was() {
    let (store, mut gate) = SlowKeyStore::new();
    store.commit(Change::put(b"k", Bytes::from_static(b"old")));
    // The read of the key fails, as a store that cannot be reached is.
    store.refuse_next_read();
    let store = Arc::new(store);
    let behind: Arc<dyn DatasetSource> = store.clone();
    let runtime = CacheRuntime::new();
    let cache = runtime
        .attach(
            local("example", "prices"),
            Some(rgproc::cache::Source::Adapter(behind)),
        )
        .await
        .unwrap();

    // A read of the key begins: the store holds its answer.
    let reading = tokio::spawn({
        let cache = cache.clone();
        async move { cache.get(b"k").await }
    });
    gate.reads_begun(1).await;

    // Meanwhile the view is taken away, as the source would not let this process read
    // the dataset.
    store.arm(Fault::RefuseReadingOnce);
    cache.put(b"other", b"v".to_vec()).await.unwrap();
    assert_eq!(
        cache.status().phase,
        CachePhase::Interrupted(Interrupt::NotPermitted)
    );

    // The store fails the read it held, for a view that is gone. That failure is not
    // the answer: the read is made again, for the view that is then, which is loaded
    // again now that the source lets it.
    gate.open();
    assert_eq!(
        reading.await.unwrap().unwrap().as_deref(),
        Some(&b"old"[..])
    );
    assert_eq!(cache.status().phase, CachePhase::Ready);
}
