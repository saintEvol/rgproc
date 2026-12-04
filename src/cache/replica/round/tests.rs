//! A round of keeping a view current, with a source that can be rebuilt, and
//! whose snapshots can be held.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use crate::cache::Allowed;
use crate::cache::CachePhase;
use crate::cache::Change;
use crate::cache::ChangeRequest;
use crate::cache::DataCursor;
use crate::cache::DatasetId;
use crate::cache::DatasetSpec;
use crate::cache::Encoding;
use crate::cache::HistoryId;
use crate::cache::Interrupt;
use crate::cache::dataset::Dataset;
use crate::cache::fill::Fill;
use crate::cache::host::Host;

use super::round;
use crate::cache::replica::step::Step;
use crate::cache::replica::testing::Rebuilt;

/// How soon a round that ended is followed by the next one, as it is kept current.
const SOON: Duration = Duration::from_millis(2);

/// A host of a replicated dataset that keeps `capacity` bytes for its view, and
/// commits through `source`.
fn hosted(capacity: usize, source: Arc<Rebuilt>) -> Arc<Dataset> {
    Arc::new(Dataset::hosted(
        DatasetSpec::replicated(
            DatasetId::new("example", "prices").unwrap(),
            Encoding::parse("text").unwrap(),
            capacity,
            Allowed {
                readers: BTreeSet::new(),
                writers: BTreeSet::new(),
            },
        ),
        Arc::new(Host {
            source,
            fill: Fill::None,
            ownership: None,
        }),
    ))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_view_left_of_another_history_is_not_loaded_again_while_nothing_changes() {
    let source = Arc::new(Rebuilt::new());
    let dataset = hosted(40, Arc::clone(&source));
    dataset.load_whole().await.unwrap();
    // The source is rebuilt, with more in it than the view keeps.
    source.rebuild(|kept| {
        for at in 0..10 {
            kept.submit(&ChangeRequest::one(Change::put(
                format!("key-{at}"),
                vec![b'v'; 10],
            )))
            .unwrap();
        }
    });
    let gone = Arc::downgrade(&dataset);
    let mut pause = SOON;
    let loaded = source.snapshots_opened();

    // Continuing the view finds another history. It is loaded again, and does not
    // fit: the round ends with the dataset seen not to fit.
    let step = round(&gone, source.as_ref(), Step::Ready, &mut pause).await;
    let Step::Full(_) = step else {
        panic!("the dataset does not fit the view: {step:?}")
    };
    assert_eq!(source.snapshots_opened(), loaded + 1);
    assert_eq!(
        dataset.phase(),
        CachePhase::Interrupted(Interrupt::Capacity)
    );

    // Nothing changed since. The view that is left is of the history before, and
    // fits: that says nothing of whether the dataset fits, and is no reason to
    // read a snapshot again.
    for _ in 0..3 {
        assert_eq!(round(&gone, source.as_ref(), step, &mut pause).await, step);
    }
    assert_eq!(
        source.snapshots_opened(),
        loaded + 1,
        "the dataset was not read again while nothing changed"
    );

    // Something changed: the dataset is looked at again.
    source.commit(Change::put(b"another", vec![b'v'; 10]));
    let looked = round(&gone, source.as_ref(), step, &mut pause).await;
    assert!(matches!(looked, Step::Full(_)), "{looked:?}");
    assert_eq!(source.snapshots_opened(), loaded + 2);
    assert_eq!(
        source.snapshots_released(),
        loaded + 2,
        "each snapshot is let go"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_change_is_taken_in_while_a_view_that_does_not_fit_is_loaded_again() {
    let source = Arc::new(Rebuilt::new());
    let dataset = hosted(40, Arc::clone(&source));
    dataset.load_whole().await.unwrap();
    // Its own change makes the view past its capacity.
    dataset
        .commit_here(ChangeRequest::one(Change::put(b"key", vec![b'v'; 100])))
        .await
        .unwrap();
    assert_eq!(
        dataset.phase(),
        CachePhase::Interrupted(Interrupt::Capacity)
    );

    // The view is loaded again from a snapshot, which is held while it is read.
    source.hold_snapshots();
    let gone = Arc::downgrade(&dataset);
    let begun = source.pages_begun();
    let let_go = source.snapshots_released();
    let loading = tokio::spawn({
        let source = Arc::clone(&source);
        async move {
            let mut pause = SOON;
            round(&gone, source.as_ref(), Step::Lost, &mut pause).await
        }
    });
    source.snapshots_begun(begun + 1).await;

    // The view says it does not fit, as it did: a change may make it fit, and is
    // taken in meanwhile.
    assert_eq!(
        dataset.phase(),
        CachePhase::Interrupted(Interrupt::Capacity)
    );
    let receipt = tokio::time::timeout(
        Duration::from_secs(1),
        dataset.commit_here(ChangeRequest::one(Change::put(b"key", b"small".to_vec()))),
    )
    .await
    .expect("the write receipt does not wait for the blocked snapshot")
    .unwrap();

    source.release_snapshots();
    let step = loading.await.unwrap();
    assert!(matches!(step, Step::Full(_)), "{step:?}");
    assert_eq!(source.snapshots_released(), let_go + 1);
    let gone = Arc::downgrade(&dataset);
    let following = tokio::spawn({
        let source = Arc::clone(&source);
        async move {
            let mut pause = SOON;
            round(&gone, source.as_ref(), step, &mut pause).await
        }
    });
    dataset
        .wait_ready(std::time::Instant::now() + Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(dataset.table().applied(), Some(receipt.cursor));
    assert_eq!(dataset.table().get(b"key").as_deref(), Some(&b"small"[..]));
    following.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_view_that_does_not_fit_rechecks_only_after_the_source_changes() {
    let source = Arc::new(Rebuilt::new());
    let dataset = hosted(40, Arc::clone(&source));
    dataset.load_whole().await.unwrap();
    let complete = dataset.table().applied();
    let too_big = dataset
        .commit_here(ChangeRequest::one(Change::put(b"key", vec![b'v'; 100])))
        .await
        .unwrap();
    assert_eq!(
        dataset.phase(),
        CachePhase::Interrupted(Interrupt::Capacity)
    );
    assert_eq!(dataset.table().applied(), complete);

    // The source can commit another change without growing the over-budget view.
    let added = dataset
        .commit_here(ChangeRequest::one(Change::put(b"more", vec![b'v'; 10])))
        .await
        .unwrap();
    assert_eq!(dataset.table().applied(), complete);
    let gone = Arc::downgrade(&dataset);
    let mut pause = SOON;
    let opened = source.snapshots_opened();

    // The source moved. The next snapshot is still too large, so the observer
    // remembers where it checked the source while retaining the older complete view.
    let step = round(
        &gone,
        source.as_ref(),
        Step::Full(too_big.cursor),
        &mut pause,
    )
    .await;
    assert_eq!(step, Step::Full(added.cursor));
    assert_eq!(source.snapshots_opened(), opened + 1);
    assert_eq!(dataset.table().applied(), complete);
    for _ in 0..3 {
        assert_eq!(round(&gone, source.as_ref(), step, &mut pause).await, step);
    }
    assert_eq!(source.snapshots_opened(), opened + 1);

    source.commit(Change::put(b"another", vec![b'v'; 10]));
    assert!(matches!(
        round(&gone, source.as_ref(), step, &mut pause).await,
        Step::Full(_)
    ));
    assert_eq!(source.snapshots_opened(), opened + 2);
    assert_eq!(
        dataset.phase(),
        CachePhase::Interrupted(Interrupt::Capacity)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_view_taken_away_for_another_reason_than_capacity_is_loaded_at_once() {
    let source = Arc::new(Rebuilt::new());
    let dataset = hosted(40, Arc::clone(&source));
    dataset.load_whole().await.unwrap();
    dataset
        .commit_here(ChangeRequest::one(Change::put(b"key", b"v".to_vec())))
        .await
        .unwrap();

    // The view is taken away, as the source would not let this process read the
    // dataset.
    dataset.fail(Interrupt::NotPermitted);
    assert_eq!(
        dataset.phase(),
        CachePhase::Interrupted(Interrupt::NotPermitted)
    );
    let gone = Arc::downgrade(&dataset);

    // The round loads the view again at once, and waits for no change: why the view
    // was taken away stands, and nothing else brings it back.
    let seen = DataCursor::start_of(HistoryId::mint());
    let loading = tokio::spawn({
        let source = Arc::clone(&source);
        async move {
            let mut pause = SOON;
            round(&gone, source.as_ref(), Step::Full(seen), &mut pause).await
        }
    });
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while dataset.phase() != CachePhase::Ready {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the view is loaded again: {:?}",
            dataset.phase()
        );
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    loading.abort();
    assert_eq!(dataset.table().get(b"key").as_deref(), Some(&b"v"[..]));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_snapshot_is_let_go_when_the_dataset_is_gone_before_it_is_read() {
    let source = Rebuilt::new();
    let mut pause = SOON;
    let step = round(&std::sync::Weak::new(), &source, Step::Lost, &mut pause).await;
    assert_eq!(step, Step::Away);
    assert_eq!(source.snapshots_opened(), 1);
    assert_eq!(source.snapshots_released(), 1);
}
