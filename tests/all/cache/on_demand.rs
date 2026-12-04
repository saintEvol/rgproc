//! A dataset that fills itself from a store behind it, one key at a time.

use std::sync::Arc;

use bytes::Bytes;
use rgproc::cache::CacheRuntime;
use rgproc::cache::DatasetId;
use rgproc::cache::DatasetSpec;
use rgproc::cache::Encoding;
use rgproc::cache::KeyLoader;
use rgproc::cache::Source;

use crate::support::GatedLoader;
use crate::support::MapLoader;

fn spec() -> DatasetSpec {
    DatasetSpec::local(
        DatasetId::new("example", "prices").unwrap(),
        Encoding::parse("text").unwrap(),
        1 << 20,
    )
}

/// Attach a dataset that fills itself from `loader`.
async fn filling(
    runtime: &CacheRuntime,
    loader: Arc<dyn KeyLoader>,
) -> rgproc::cache::DatasetCache {
    runtime
        .attach(spec(), Some(Source::OnDemand(loader)))
        .await
        .unwrap()
}

#[tokio::test]
async fn a_key_the_view_lacks_is_read_from_the_store_once() {
    let runtime = CacheRuntime::new();
    let store = MapLoader::new();
    store.set(b"apple", b"3");
    let cache = filling(&runtime, Arc::new(store.clone())).await;

    // The first read goes to the store, and takes the value into the view.
    assert_eq!(
        cache.get(b"apple").await.unwrap().as_deref(),
        Some(&b"3"[..])
    );
    assert_eq!(store.reads(), 1);
    assert_eq!(
        cache.get(b"apple").await.unwrap().as_deref(),
        Some(&b"3"[..])
    );
    assert_eq!(store.reads(), 1, "the second read comes from the view");
    // A key the store lacks is a miss: the store may not hold every key.
    assert_eq!(
        cache.get(b"pear").await,
        Err(rgproc::cache::CacheError::Miss)
    );
}

#[tokio::test]
async fn a_change_made_here_is_not_a_change_of_the_store() {
    let runtime = CacheRuntime::new();
    let store = MapLoader::new();
    store.set(b"k", b"from the store");
    let cache = filling(&runtime, Arc::new(store.clone())).await;

    cache.put(b"k", b"made here".to_vec()).await.unwrap();
    assert_eq!(
        cache.get(b"k").await.unwrap().as_deref(),
        Some(&b"made here"[..])
    );
    assert_eq!(
        store.reads(),
        0,
        "a key the view holds is not read from the store"
    );
}

#[tokio::test]
async fn a_fill_that_arrives_after_the_key_changed_does_not_overwrite_it() {
    let runtime = CacheRuntime::new();
    let (loader, mut gate) = GatedLoader::new([(b"k".to_vec(), Bytes::from_static(b"old"))]);
    let cache = filling(&runtime, Arc::new(loader)).await;

    // The read of the key begins, and takes its time.
    let reading = {
        let cache = cache.clone();
        tokio::spawn(async move { cache.get(b"k").await })
    };
    gate.reads_begun(1).await;
    // Another caller sets the key while the read is under way.
    cache.put(b"k", b"new".to_vec()).await.unwrap();
    gate.open();

    // The fill arrives late. What the caller gets is the key as it is now.
    assert_eq!(
        reading.await.unwrap().unwrap(),
        Some(Bytes::from_static(b"new"))
    );
    assert_eq!(
        cache.get(b"k").await.unwrap(),
        Some(Bytes::from_static(b"new"))
    );
}

#[tokio::test]
async fn a_fill_that_arrives_after_the_key_was_removed_does_not_bring_it_back() {
    let runtime = CacheRuntime::new();
    let (loader, mut gate) = GatedLoader::new([(b"k".to_vec(), Bytes::from_static(b"old"))]);
    let cache = filling(&runtime, Arc::new(loader)).await;

    let reading = {
        let cache = cache.clone();
        tokio::spawn(async move { cache.get(b"k").await })
    };
    gate.reads_begun(1).await;
    cache.delete(b"k").await.unwrap();
    gate.open();

    assert_eq!(reading.await.unwrap().unwrap(), None);
    assert_eq!(cache.get(b"k").await.unwrap(), None);
}

#[tokio::test]
async fn misses_of_one_key_that_overlap_are_one_read_of_the_store() {
    let runtime = CacheRuntime::new();
    let (loader, mut gate) = GatedLoader::new([(b"k".to_vec(), Bytes::from_static(b"v"))]);
    let cache = filling(&runtime, Arc::new(loader)).await;

    let mut readers = Vec::new();
    for _ in 0..5 {
        let cache = cache.clone();
        readers.push(tokio::spawn(async move { cache.get(b"k").await }));
    }
    // Every reader asks while the one read is under way.
    gate.reads_begun(1).await;
    tokio::task::yield_now().await;
    gate.open();

    for reader in readers {
        assert_eq!(
            reader.await.unwrap().unwrap(),
            Some(Bytes::from_static(b"v"))
        );
    }
    // A later miss-free read, and no second read of the store: the view holds the key.
    assert_eq!(cache.entries().unwrap().len(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_fill_nobody_waits_for_any_more_is_made_again_by_the_next_one() {
    let (loader, mut gate) = GatedLoader::new([(b"k".to_vec(), Bytes::from_static(b"v"))]);
    let runtime = CacheRuntime::new();
    let cache = filling(&runtime, Arc::new(loader)).await;

    // A read of the key begins, and waits at the loader. A second one waits for it.
    let first = tokio::spawn({
        let cache = cache.clone();
        async move { cache.get(b"k").await }
    });
    gate.reads_begun(1).await;
    let second = tokio::spawn({
        let cache = cache.clone();
        async move { cache.get(b"k").await }
    });

    // The first caller goes away for good, with its fill under way.
    first.abort();
    assert!(first.await.unwrap_err().is_cancelled());

    // The loader lets reads through. The second caller is not left waiting for a fill
    // nobody makes: it gets its answer.
    gate.open();
    assert_eq!(second.await.unwrap().unwrap().as_deref(), Some(&b"v"[..]));
    assert_eq!(cache.get(b"k").await.unwrap().as_deref(), Some(&b"v"[..]));
}

#[tokio::test]
async fn a_loader_that_cannot_be_asked_says_nothing_of_the_view() {
    let runtime = CacheRuntime::new();
    let (loader, gate) = GatedLoader::new([(b"k".to_vec(), Bytes::from_static(b"v"))]);
    loader.refuse_next_read();
    let cache = filling(&runtime, Arc::new(loader)).await;
    gate.open();

    // The read fails, as the layer behind the dataset answered. That layer is not the
    // source: the view is as current as it was.
    assert_eq!(
        cache.get(b"k").await,
        Err(rgproc::cache::CacheError::Unavailable(
            "the layer behind the dataset cannot be reached".to_owned()
        ))
    );
    assert_eq!(cache.status().phase, rgproc::cache::CachePhase::Ready);

    // The next read asks the layer again, and fills the key.
    assert_eq!(
        cache.get(b"k").await.unwrap(),
        Some(Bytes::from_static(b"v"))
    );
}
