//! Where the view of a dataset stands, and how it is brought back when it is not
//! current with what commits its changes.

use super::setup::local;

use std::sync::Arc;
use std::time::Duration;
use std::time::Instant;

use bytes::Bytes;
use rgproc::cache::CacheError;
use rgproc::cache::CachePhase;
use rgproc::cache::CacheRuntime;
use rgproc::cache::Change;
use rgproc::cache::DataCursor;
use rgproc::cache::DatasetId;
use rgproc::cache::DatasetSource;
use rgproc::cache::DatasetSpec;
use rgproc::cache::Encoding;
use rgproc::cache::HistoryId;
use rgproc::cache::Interrupt;
use rgproc::cache::MemorySource;
use rgproc::cache::Source;

use crate::support::Fault;
use crate::support::Replaying;
use crate::support::SlowKeyStore;

#[tokio::test]
async fn waiting_for_a_cursor_ends_when_the_view_reaches_it() {
    let runtime = CacheRuntime::new();
    let cache = runtime
        .attach(local("example", "prices"), None)
        .await
        .unwrap();
    let soon = Instant::now() + Duration::from_secs(5);

    let receipt = cache.put(b"k", b"v".to_vec()).await.unwrap();
    cache.wait_applied(receipt.cursor, soon).await.unwrap();

    // A cursor of another history is not reached by waiting either.
    let elsewhere = DataCursor::new(HistoryId::mint(), receipt.cursor.position);
    let brief = Instant::now() + Duration::from_millis(50);
    assert_eq!(
        cache.wait_applied(elsewhere, brief).await,
        Err(CacheError::Timeout {
            applied: Some(receipt.cursor)
        })
    );
}

#[tokio::test]
async fn the_configured_capacity_bounds_the_local_view_after_updates() {
    let runtime = CacheRuntime::new();
    let spec = DatasetSpec::local(
        DatasetId::new("example", "prices").unwrap(),
        Encoding::parse("text").unwrap(),
        16,
    );
    let cache = runtime.attach(spec, None).await.unwrap();
    let first = cache.put(b"a", vec![b'v'; 12]).await.unwrap();
    for key in [b"b", b"c"] {
        assert_eq!(
            cache.put(key, vec![b'v'; 12]).await,
            Err(CacheError::Capacity)
        );
    }
    assert_eq!(cache.status().bytes, 13);
    assert_eq!(cache.status().phase, CachePhase::Ready);
    let read = cache.get_stale(b"a").unwrap();
    assert_eq!(read.cursor, first.cursor);
    assert_eq!(read.value.unwrap().len(), 12);

    // A transaction can use space that it releases in the same batch.
    let replacement = cache
        .write([Change::put(b"b", vec![b'v'; 12]), Change::delete(b"a")])
        .await
        .unwrap();
    let removed = cache.get_stale(b"a").unwrap();
    assert_eq!(removed.cursor, replacement.cursor);
    assert_eq!(removed.value, None);
    assert_eq!(cache.status().bytes, 13);
}

#[tokio::test]
async fn a_dataset_past_its_capacity_loses_its_readiness() {
    let runtime = CacheRuntime::new();
    let spec = DatasetSpec::local(
        DatasetId::new("example", "prices").unwrap(),
        Encoding::parse("text").unwrap(),
        64,
    );
    let cache = runtime
        .attach(spec, Some(Source::Memory(Arc::new(MemorySource::new()))))
        .await
        .unwrap();

    let first = cache.put(b"k", vec![0u8; 16]).await.unwrap();
    assert_eq!(cache.status().phase, CachePhase::Ready);

    // The dataset outgrows what this process keeps for it.
    cache.put(b"k", vec![0u8; 100]).await.unwrap();
    let status = cache.status();
    assert_eq!(status.phase, CachePhase::Interrupted(Interrupt::Capacity));
    assert!(status.bytes <= status.capacity);
    assert_eq!(
        cache.get(b"k").await,
        Err(CacheError::Interrupted(Interrupt::Capacity))
    );
    // What the view holds is still there for a caller that accepts it as it is.
    let stale = cache.get_stale(b"k").unwrap();
    assert_eq!(stale.cursor, first.cursor);
    assert_eq!(stale.value.unwrap().len(), 16);

    // A view past its capacity still takes a change: a removal is how it fits again.
    cache.delete(b"k").await.unwrap();
    assert_eq!(cache.status().phase, CachePhase::Ready);
    assert_eq!(cache.get(b"k").await.unwrap(), None);
}

#[tokio::test]
async fn a_change_the_view_did_not_take_in_is_taken_in_before_the_view_is_used_again() {
    let store = Arc::new(Replaying::plain());
    let runtime = CacheRuntime::new();
    let cache = runtime
        .attach(
            local("example", "prices"),
            Some(rgproc::cache::Source::Adapter(store.clone())),
        )
        .await
        .unwrap();

    // The store takes the next change, and then cannot say what it is for a moment.
    store.arm(Fault::RefuseOnce);
    let committed = cache.put(b"k", b"v".to_vec()).await.unwrap();
    assert_eq!(committed.cursor.position, 1);
    // The change is in the store, and the view says it is not current with it.
    assert_eq!(store.head().await.unwrap().position, 1);
    assert_eq!(
        cache.status().phase,
        CachePhase::Interrupted(Interrupt::Disconnected)
    );

    // The next use of the view takes in what it missed first.
    assert_eq!(cache.get(b"k").await.unwrap().as_deref(), Some(&b"v"[..]));
    assert_eq!(cache.status().phase, CachePhase::Ready);
    assert_eq!(cache.status().applied, store.head().await.ok());
    // And a change after it is taken in as changes are.
    cache.put(b"k2", b"v2".to_vec()).await.unwrap();
    assert_eq!(cache.entries().unwrap().len(), 2);
    assert_eq!(cache.status().applied, store.head().await.ok());
}

#[tokio::test]
async fn a_view_that_missed_a_change_is_loaded_again_before_it_is_used() {
    let store = Arc::new(Replaying::plain());
    let runtime = CacheRuntime::new();
    let cache = runtime
        .attach(
            local("example", "prices"),
            Some(rgproc::cache::Source::Adapter(store.clone())),
        )
        .await
        .unwrap();
    cache.put(b"k", b"v".to_vec()).await.unwrap();

    // The store answers with a change that does not follow the view: one in between is
    // missing. That cannot be read in: the view says it is behind.
    store.arm(Fault::SkipOne);
    store.commit(Change::put(b"gone", b"1".to_vec()));
    cache.put(b"k", b"later".to_vec()).await.unwrap();
    assert_eq!(
        cache.status().phase,
        CachePhase::Interrupted(Interrupt::Behind)
    );

    // The next use of the view loads it again, whole: nothing of what was missed is
    // left out.
    assert_eq!(
        cache.get(b"k").await.unwrap().as_deref(),
        Some(&b"later"[..])
    );
    assert_eq!(
        cache.get(b"gone").await.unwrap().as_deref(),
        Some(&b"1"[..])
    );
    assert_eq!(cache.status().phase, CachePhase::Ready);
    assert_eq!(cache.status().applied, store.head().await.ok());
}

#[tokio::test]
async fn a_change_the_source_took_without_answering_is_in_the_view_before_it_is_used_again() {
    let store = Arc::new(Replaying::plain());
    let runtime = CacheRuntime::new();
    let cache = runtime
        .attach(
            local("example", "prices"),
            Some(rgproc::cache::Source::Adapter(store.clone())),
        )
        .await
        .unwrap();

    // The store takes the change, and its answer is lost. The view is not said to be
    // current with the store.
    store.arm(Fault::LoseAnswerOnce);
    let error = cache.put(b"k", b"v".to_vec()).await.unwrap_err();
    let CacheError::Indeterminate { request, .. } = error else {
        panic!("the write lost its receipt: {error:?}");
    };
    assert_eq!(store.head().await.unwrap().position, 1);
    assert_eq!(
        cache.status().phase,
        CachePhase::Interrupted(Interrupt::Disconnected)
    );

    // The next use of the view takes the change in first.
    assert_eq!(cache.get(b"k").await.unwrap().as_deref(), Some(&b"v"[..]));
    assert_eq!(cache.status().phase, CachePhase::Ready);
    assert_eq!(cache.submit(request).await.unwrap().cursor.position, 1);
    assert_eq!(store.head().await.unwrap().position, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_read_that_was_under_way_when_the_view_started_over_is_answered_from_the_view_that_is_now()
 {
    let (store, mut gate) = SlowKeyStore::new();
    let store = Arc::new(store);
    let behind: Arc<dyn DatasetSource> = store.clone();
    store.commit(Change::put(b"k", Bytes::from_static(b"kept")));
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

    // The view has to start over meanwhile: the store says its changes are no longer
    // kept, and the next change loads the view again from where the store is.
    store.arm(Fault::BehindOnce);
    cache.put(b"x", b"1".to_vec()).await.unwrap();
    assert_eq!(
        cache.status().phase,
        CachePhase::Interrupted(Interrupt::Behind)
    );
    cache.put(b"y", b"2".to_vec()).await.unwrap();
    assert_eq!(cache.status().phase, CachePhase::Ready);
    assert!(
        cache
            .entries()
            .unwrap()
            .iter()
            .all(|entry| entry.key != b"k"),
        "nothing of the key is in the view that started since"
    );

    // The read gets through. It is not answered from the view that started since as
    // if the dataset had no such key: it is made again for that view.
    gate.open();
    assert_eq!(
        reading.await.unwrap().unwrap().as_deref(),
        Some(&b"kept"[..])
    );
    assert_eq!(
        cache.get(b"k").await.unwrap().as_deref(),
        Some(&b"kept"[..])
    );
    // The key was read from the store twice: once for the view before, once for the
    // view since.
    gate.reads_begun(2).await;
}

#[tokio::test]
async fn a_change_the_source_refuses_takes_nothing_from_the_view() {
    let store = Arc::new(Replaying::plain());
    let runtime = CacheRuntime::new();
    let cache = runtime
        .attach(
            local("example", "prices"),
            Some(rgproc::cache::Source::Adapter(store.clone())),
        )
        .await
        .unwrap();
    cache.put(b"k", b"v".to_vec()).await.unwrap();

    // The store refuses the next change, and lets nothing of it in. The view is as
    // current as it was.
    store.arm(Fault::RefuseChangeOnce);
    assert_eq!(
        cache.put(b"k", b"again".to_vec()).await,
        Err(CacheError::NotPermitted)
    );
    assert_eq!(cache.status().phase, CachePhase::Ready);
    assert_eq!(cache.get(b"k").await.unwrap().as_deref(), Some(&b"v"[..]));

    // The change after it goes through.
    cache.put(b"k", b"third".to_vec()).await.unwrap();
    assert_eq!(
        cache.get(b"k").await.unwrap().as_deref(),
        Some(&b"third"[..])
    );
}

#[tokio::test]
async fn a_view_the_source_would_not_let_read_is_asked_again_and_loaded_once_it_may() {
    let store = Arc::new(Replaying::plain());
    let runtime = CacheRuntime::new();
    let cache = runtime
        .attach(
            local("example", "prices"),
            Some(rgproc::cache::Source::Adapter(store.clone())),
        )
        .await
        .unwrap();
    cache.put(b"k", b"v".to_vec()).await.unwrap();

    // The source says this process may not read the dataset. The change was taken all
    // the same, and the view is taken away.
    store.arm(Fault::RefuseReadingOnce);
    cache.put(b"k", b"again".to_vec()).await.unwrap();
    assert_eq!(
        cache.status().phase,
        CachePhase::Interrupted(Interrupt::NotPermitted)
    );
    assert_eq!(cache.status().applied, None);

    // The next use of the view asks the source again. It may now: the view is loaded,
    // with the change that was taken while it was taken away.
    assert_eq!(
        cache.get(b"k").await.unwrap().as_deref(),
        Some(&b"again"[..])
    );
    assert_eq!(cache.status().phase, CachePhase::Ready);
    assert_eq!(cache.status().applied, store.head().await.ok());
}

#[tokio::test]
async fn waiting_for_a_view_that_was_taken_away_asks_the_source_again_until_it_may() {
    let store = Arc::new(Replaying::plain());
    let runtime = CacheRuntime::new();
    let cache = runtime
        .attach(
            local("example", "prices"),
            Some(rgproc::cache::Source::Adapter(store.clone())),
        )
        .await
        .unwrap();
    cache.put(b"k", b"v".to_vec()).await.unwrap();

    // The source says this process may not read the dataset. The change was taken all
    // the same, and the view is taken away. A view that holds nothing does not say the
    // key is not in the dataset: it says why it holds nothing.
    store.arm(Fault::RefuseReadingOnce);
    cache.put(b"k", b"again".to_vec()).await.unwrap();
    assert_eq!(
        cache.get_stale(b"k"),
        Err(CacheError::Interrupted(Interrupt::NotPermitted))
    );
    assert_eq!(
        cache.cursor_of(b"k"),
        Err(CacheError::Interrupted(Interrupt::NotPermitted))
    );

    // Nothing reads. Waiting for the view to be ready is what asks the source again.
    // The first ask is refused too, as the store was asked once more before it let go.
    store.arm(Fault::RefuseReadingOnce);
    cache
        .wait_ready(Instant::now() + Duration::from_secs(10))
        .await
        .expect("the view is ready again once the source lets it");
    assert!(
        store.played(),
        "the view was asked again after it was refused"
    );
    assert_eq!(cache.status().phase, CachePhase::Ready);
    assert_eq!(cache.status().applied, store.head().await.ok());
    // The view has the change that was taken while it was taken away.
    assert_eq!(
        cache.get(b"k").await.unwrap().as_deref(),
        Some(&b"again"[..])
    );
}

#[tokio::test]
async fn a_change_the_source_answers_as_of_another_history_interrupts_the_view() {
    let store = Arc::new(Replaying::plain());
    let runtime = CacheRuntime::new();
    let cache = runtime
        .attach(
            local("example", "prices"),
            Some(rgproc::cache::Source::Adapter(store.clone())),
        )
        .await
        .unwrap();
    cache.put(b"k", b"v".to_vec()).await.unwrap();

    // The source answers the next change as one that was rebuilt meanwhile does.
    // Nothing is in, and the view is not said to be current with the source.
    store.arm(Fault::ChangeOfAnotherHistoryOnce);
    assert_eq!(
        cache.put(b"k", b"again".to_vec()).await,
        Err(CacheError::Interrupted(Interrupt::HistoryChanged))
    );
    assert_eq!(
        cache.status().phase,
        CachePhase::Interrupted(Interrupt::HistoryChanged)
    );

    // The next use of the view loads it again, from where the source is.
    assert_eq!(cache.get(b"k").await.unwrap().as_deref(), Some(&b"v"[..]));
    assert_eq!(cache.status().phase, CachePhase::Ready);
    assert_eq!(cache.status().applied, store.head().await.ok());
}

#[tokio::test]
async fn a_view_whose_reloading_failed_is_loaded_again_by_the_next_use() {
    let store = Arc::new(Replaying::plain());
    let runtime = CacheRuntime::new();
    let cache = runtime
        .attach(
            local("example", "prices"),
            Some(rgproc::cache::Source::Adapter(store.clone())),
        )
        .await
        .unwrap();
    cache.put(b"k", b"v".to_vec()).await.unwrap();

    // The source would not let this process read the dataset: the view is taken away.
    store.arm(Fault::RefuseReadingOnce);
    cache.put(b"k", b"again".to_vec()).await.unwrap();
    assert_eq!(cache.status().applied, None);

    // The next use loads the view again, and the store cannot say where it is just
    // then. The view is said to have lost the source, and still holds nothing.
    store.arm(Fault::RefuseLoadingOnce);
    assert_eq!(
        cache.get(b"k").await,
        Err(CacheError::Unavailable(
            "the store cannot be loaded from".to_owned()
        ))
    );
    assert_eq!(
        cache.status().phase,
        CachePhase::Interrupted(Interrupt::Disconnected)
    );
    assert_eq!(cache.status().applied, None);

    // That is not where it stays: the next use asks the store again, and the view is
    // loaded with what was taken while it was taken away.
    assert_eq!(
        cache.get(b"k").await.unwrap().as_deref(),
        Some(&b"again"[..])
    );
    assert_eq!(cache.status().phase, CachePhase::Ready);
}

#[tokio::test]
async fn waiting_for_a_view_asks_the_store_again_at_most_after_a_while() {
    let store = Arc::new(Replaying::plain());
    let runtime = CacheRuntime::new();
    let cache = runtime
        .attach(
            local("example", "prices"),
            Some(rgproc::cache::Source::Adapter(store.clone())),
        )
        .await
        .unwrap();
    cache.put(b"k", b"v".to_vec()).await.unwrap();

    // The store lost what came after the view, and cannot be loaded from. The view is
    // behind, and stays interrupted.
    store.arm(Fault::LostChanges);
    cache.put(b"k", b"again".to_vec()).await.unwrap();
    assert_eq!(
        cache.status().phase,
        CachePhase::Interrupted(Interrupt::Behind)
    );

    // Waiting for the view asks the store, and each asking moves the view from one
    // interruption to another. That is no reason to ask again at once: the store is
    // asked at most after a while, and said to come back later it is left alone.
    let asked = store.asked();
    let begun = Instant::now();
    let refused = cache.wait_ready(begun + Duration::from_millis(300)).await;
    assert_eq!(
        refused,
        Err(CacheError::Interrupted(Interrupt::Disconnected))
    );
    assert!(
        store.asked() - asked <= 2,
        "the store was asked {} times in 300 ms",
        store.asked() - asked
    );
}
