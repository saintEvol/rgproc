//! What a process cannot hold of the dataset, it does not pretend to.

use std::sync::Arc;
use std::time::Duration;

use rgproc::cache::CacheError;
use rgproc::cache::CachePhase;
use rgproc::cache::DatasetSource;
use rgproc::cache::Interrupt;
use rgproc::cache::MemorySource;
use rgproc::cache::Source;

use crate::support::CountingSource;
use crate::support::Processes;
use crate::support::Who;
use crate::support::await_condition;

use super::setup::CAPACITY;
use super::setup::SOON;
use super::setup::hosting;
use super::setup::key;
use super::setup::soon;
use super::setup::spec;
use super::setup::value;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dataset_past_the_capacity_of_a_process_loses_readiness_there() {
    let processes = Processes::start().await;
    let dataset = processes.dataset("example", "prices");
    let source = CountingSource::new().shared();
    let host = processes
        .process(Who::Admin, std::slice::from_ref(&dataset.source_name()))
        .await;
    let second = processes.onlooker(Who::Observer).await;
    let at_host = hosting(
        &host,
        spec(&dataset, CAPACITY),
        Source::Adapter(source.clone()),
    )
    .await;
    // The second process keeps 300 decoded bytes for the dataset: the first ten keys
    // and values fit, a hundred do not.
    let at_second = second
        .runtime
        .attach(spec(&dataset, 300), None)
        .await
        .unwrap();
    for at in 0..10 {
        at_host.put(key(at), value(at)).await.unwrap();
    }
    await_condition("ten keys are in the small view", SOON, || async {
        at_second.entries().unwrap().len() == 10
    })
    .await;
    let snapshots = source.snapshots_opened();

    // The dataset grows past what the process keeps. Its view loses readiness, and
    // keeps what it took in until then.
    for at in 10..100 {
        at_host.put(key(at), value(at)).await.unwrap();
    }
    await_condition(
        "the view is past the capacity of its process",
        SOON,
        || async { at_second.status().phase == CachePhase::Interrupted(Interrupt::Capacity) },
    )
    .await;
    let status = at_second.status();
    assert!(status.bytes <= status.capacity);
    assert_eq!(
        at_second.get(&key(0)).await,
        Err(CacheError::Interrupted(Interrupt::Capacity))
    );
    // A caller that accepts a view that may be old gets the last complete keys.
    assert_eq!(
        at_second.get_stale(&key(0)).unwrap().value.as_deref(),
        Some(value(0).as_slice())
    );
    // The other process is not affected.
    assert_eq!(at_host.status().phase, CachePhase::Ready);
    assert_eq!(at_host.entries().unwrap().len(), 100);

    // The dataset does not fit however it is read. A change may be what makes it fit,
    // so each is a reason to look again, but not more than once in a while: while
    // changes keep coming, the view is not loaded again from one to the next.
    for at in 100..400 {
        at_host.put(key(at), value(at)).await.unwrap();
    }
    tokio::time::sleep(Duration::from_millis(200)).await;
    let looked = source.snapshots_opened();
    assert!(
        looked <= snapshots + 2,
        "the view is not loaded again for every change: {} snapshots for 2 views",
        looked
    );
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert!(
        source.snapshots_opened() <= looked + 1,
        "changes that keep coming do not make the view load again and again"
    );
    assert_eq!(
        at_second.status().phase,
        CachePhase::Interrupted(Interrupt::Capacity)
    );

    // Keys are removed until the dataset fits again: the first twenty stay. The view
    // looks again once a change came, and is ready.
    for at in 20..400 {
        at_host.delete(key(at)).await.unwrap();
    }
    await_condition("the view fits the dataset again", SOON, || async {
        at_second.status().phase == CachePhase::Ready
    })
    .await;
    assert!(source.snapshots_opened() > snapshots);
    assert_eq!(at_second.entries().unwrap().len(), 20);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dataset_too_large_to_load_is_not_staged_whole() {
    let processes = Processes::start().await;
    let dataset = processes.dataset("example", "prices");
    let host = processes
        .process(Who::Admin, std::slice::from_ref(&dataset.source_name()))
        .await;
    let second = processes.onlooker(Who::Observer).await;
    let at_host = hosting(
        &host,
        spec(&dataset, CAPACITY),
        Source::Memory(Arc::new(MemorySource::new())),
    )
    .await;
    for at in 0..100 {
        at_host.put(key(at), value(at)).await.unwrap();
    }

    // A process that keeps 300 decoded bytes loads nothing of the 100 keys: reading
    // stops as soon as the dataset is seen to be past the capacity.
    let at_second = second
        .runtime
        .attach(spec(&dataset, 300), None)
        .await
        .unwrap();
    await_condition(
        "the view is past the capacity of its process",
        SOON,
        || async { at_second.status().phase == CachePhase::Interrupted(Interrupt::Capacity) },
    )
    .await;
    let status = at_second.status();
    assert!(status.bytes <= status.capacity);
    assert_eq!(at_second.entries().unwrap(), Vec::new());
    assert_eq!(
        at_second.get(&key(0)).await,
        Err(CacheError::Interrupted(Interrupt::Capacity))
    );
    // A view that holds nothing does not say the key is not in the dataset: it says
    // why it holds nothing.
    assert_eq!(
        at_second.get_stale(&key(0)),
        Err(CacheError::Interrupted(Interrupt::Capacity))
    );
    // The other process is not affected.
    assert_eq!(at_host.status().phase, CachePhase::Ready);
    assert_eq!(at_host.entries().unwrap().len(), 100);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_view_that_does_not_fit_is_not_made_bigger_when_its_source_is_back() {
    let processes = Processes::start().await;
    let dataset = processes.dataset("example", "prices");
    let source_name = dataset.source_name();
    let memory = Arc::new(MemorySource::new());
    let whole = spec(&dataset, CAPACITY);
    let host = processes
        .process(Who::Admin, std::slice::from_ref(&source_name))
        .await;
    let at_host = hosting(&host, whole.clone(), Source::Memory(Arc::clone(&memory))).await;
    let second = processes.onlooker(Who::Observer).await;
    // The second process keeps 300 decoded bytes: the first ten keys fit, more do not.
    let at_second = second
        .runtime
        .attach(spec(&dataset, 300), None)
        .await
        .unwrap();
    for at in 0..30 {
        at_host.put(key(at), value(at)).await.unwrap();
    }
    await_condition(
        "the view is past the capacity of its process",
        SOON,
        || async { at_second.status().phase == CachePhase::Interrupted(Interrupt::Capacity) },
    )
    .await;
    let held = at_second.status().applied;

    // The host is gone, and another takes the source over with more in it. The view
    // that does not fit takes nothing of that in: it is not made bigger.
    drop(at_host);
    drop(host);
    let successor = processes
        .take_over(Who::Writer, &[source_name], processes.any_way())
        .await;
    let at_successor = hosting(&successor, whole.clone(), Source::Memory(memory)).await;
    for at in 30..60 {
        at_successor.put(key(at), value(at)).await.unwrap();
    }
    tokio::time::sleep(Duration::from_millis(500)).await;
    let status = at_second.status();
    assert_eq!(status.phase, CachePhase::Interrupted(Interrupt::Capacity));
    assert_eq!(status.applied, held, "the view took in nothing");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_view_that_fits_again_because_a_value_got_smaller_is_ready_again() {
    let processes = Processes::start().await;
    let dataset = processes.dataset("example", "prices");
    let host = processes
        .process(Who::Admin, std::slice::from_ref(&dataset.source_name()))
        .await;
    let at_host = hosting(
        &host,
        spec(&dataset, CAPACITY),
        Source::Memory(Arc::new(MemorySource::new())),
    )
    .await;
    // The second process keeps 40 decoded bytes: a value of a hundred does not fit,
    // one of five does.
    let second = processes.onlooker(Who::Observer).await;
    let at_second = second
        .runtime
        .attach(spec(&dataset, 40), None)
        .await
        .unwrap();
    at_host.put(key(0), vec![b'v'; 100]).await.unwrap();
    await_condition(
        "the view is past the capacity of its process",
        SOON,
        || async { at_second.status().phase == CachePhase::Interrupted(Interrupt::Capacity) },
    )
    .await;

    // Nothing is removed. The value is overwritten with a smaller one, and the dataset
    // fits again: the view looks once a change came, and is ready.
    let smaller = at_host.put(key(0), b"small".to_vec()).await.unwrap();
    at_host.wait_applied(smaller.cursor, soon()).await.unwrap();
    at_host.wait_ready(soon()).await.unwrap();
    await_condition("the view fits the dataset again", SOON, || async {
        at_second.status().phase == CachePhase::Ready
    })
    .await;
    let held = at_second.entries().unwrap();
    assert_eq!(held.len(), 1);
    assert_eq!(held[0].key, key(0));
    assert_eq!(held[0].value.as_ref(), b"small");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_host_whose_own_change_made_its_view_fit_is_not_said_to_be_full_again() {
    let processes = Processes::start().await;
    let dataset = processes.dataset("example", "prices");
    let source = CountingSource::new().shared();
    let behind: Arc<dyn DatasetSource> = source.clone();
    let host = processes
        .process(Who::Admin, std::slice::from_ref(&dataset.source_name()))
        .await;
    // The host keeps 40 decoded bytes for its own view.
    let at_host = hosting(&host, spec(&dataset, 40), Source::Adapter(behind)).await;

    // Its own change makes its view past its capacity.
    at_host.put(key(0), vec![b'v'; 100]).await.unwrap();
    assert_eq!(
        at_host.status().phase,
        CachePhase::Interrupted(Interrupt::Capacity)
    );

    // Its next change makes the view fit again.
    let smaller = at_host.put(key(0), b"small".to_vec()).await.unwrap();
    at_host.wait_applied(smaller.cursor, soon()).await.unwrap();
    at_host.wait_ready(soon()).await.unwrap();
    assert_eq!(at_host.status().phase, CachePhase::Ready);

    let snapshots = source.snapshots_opened();
    // The view is restored by the host's own write. What follows the dataset in
    // the background does not put it back as full, and does not load it again.
    tokio::time::sleep(Duration::from_millis(2500)).await;
    assert_eq!(at_host.status().phase, CachePhase::Ready);
    assert_eq!(
        source.snapshots_opened(),
        snapshots,
        "the view was not loaded again"
    );
    assert_eq!(
        at_host.get(&key(0)).await.unwrap().as_deref(),
        Some(&b"small"[..])
    );
}
