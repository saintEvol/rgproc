//! How a view is loaded: with the changes made while it loaded, and again when it
//! cannot continue from where it is.

use std::sync::Arc;

use bytes::Bytes;
use rgproc::cache::CacheError;
use rgproc::cache::CachePhase;
use rgproc::cache::Change;
use rgproc::cache::ChangeRequest;
use rgproc::cache::DatasetSource;
use rgproc::cache::Entry;
use rgproc::cache::Interrupt;
use rgproc::cache::MemorySource;
use rgproc::cache::Source;

use crate::support::Fault;
use crate::support::Processes;
use crate::support::Replaying;
use crate::support::SlowStore;
use crate::support::Who;
use crate::support::await_condition;

use super::setup::CAPACITY;
use super::setup::SOON;
use super::setup::applied_everywhere;
use super::setup::hosting;
use super::setup::key;
use super::setup::one_revision;
use super::setup::replica;
use super::setup::soon;
use super::setup::spec;
use super::setup::value;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn changes_made_while_a_view_loads_are_in_it_once_it_is_ready() {
    let processes = Processes::start().await;
    let dataset = processes.dataset("example", "prices");
    let host = processes
        .process(Who::Admin, std::slice::from_ref(&dataset.source_name()))
        .await;
    let (store, mut hold) = SlowStore::new();
    let spec = spec(&dataset, CAPACITY);
    let at_host = hosting(&host, spec.clone(), Source::Adapter(Arc::new(store))).await;
    for at in 0..50 {
        at_host.put(key(at), value(at)).await.unwrap();
    }

    // Another process loads the dataset. Its snapshot is held while it is read, and
    // the dataset changes in the meantime.
    let second = processes.onlooker(Who::Observer).await;
    hold.close();
    let at_second = second
        .runtime
        .attach(spec.clone(), None)
        .await
        .expect("a process that hosts nothing attaches");
    // The second snapshot the store served: the first is the one the host loaded.
    hold.snapshots_begun(2).await;
    assert_eq!(at_second.status().phase, CachePhase::CatchingUp);
    assert!(
        at_second.entries().unwrap().is_empty(),
        "nothing of a loading view is visible"
    );
    assert_eq!(at_second.get(&key(0)).await, Err(CacheError::NotLoaded));
    for at in 50..60 {
        at_host.put(key(at), value(at)).await.unwrap();
    }
    at_host
        .put(key(0), b"changed while loading".to_vec())
        .await
        .unwrap();

    hold.release();
    at_second
        .wait_ready(soon())
        .await
        .expect("the view becomes ready");
    one_revision(&[&at_host, &at_second]);
    assert_eq!(at_second.entries().unwrap().len(), 60);
    assert_eq!(
        at_second.get(&key(0)).await.unwrap().as_deref(),
        Some(&b"changed while loading"[..])
    );
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_view_that_hears_its_changes_are_no_longer_kept_is_loaded_again() {
    let processes = Processes::start().await;
    let dataset = processes.dataset("example", "prices");
    let store = Arc::new(Replaying::new(Fault::ClaimCompacted));
    store.commit(Change::put(key(0), Bytes::from(value(0))));
    let host = processes
        .process(Who::Admin, std::slice::from_ref(&dataset.source_name()))
        .await;
    let second = processes.onlooker(Who::Observer).await;
    let spec = spec(&dataset, CAPACITY);
    let at_host = hosting(&host, spec.clone(), Source::Adapter(store.clone())).await;
    let at_second = replica(&second, spec.clone()).await;
    one_revision(&[&at_host, &at_second]);
    // Each of the two views was loaded from the store once.
    assert_eq!(store.snapshots_opened(), 2);

    // The store changes. From now on, whoever asks for what comes after a cursor that
    // is behind is told, again and again, that changes are no longer kept.
    store.commit(Change::put(key(1), Bytes::from(value(1))));
    await_condition("the fault is played", SOON, || async { store.played() }).await;
    let head = DatasetSource::head(store.as_ref()).await.unwrap();
    // No view can read its way there from where it was. Each is loaded again from a
    // snapshot of the store, and holds the change.
    applied_everywhere(&[&at_host, &at_second], head).await;
    one_revision(&[&at_host, &at_second]);
    assert_eq!(at_host.entries().unwrap().len(), 2);
    assert_eq!(at_second.entries().unwrap().len(), 2);
    assert_eq!(
        store.snapshots_opened(),
        4,
        "both views were loaded again, once each"
    );
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_source_that_started_another_history_is_loaded_again() {
    let processes = Processes::start().await;
    let dataset = processes.dataset("example", "prices");
    let host = processes
        .process(Who::Admin, std::slice::from_ref(&dataset.source_name()))
        .await;
    let memory = Arc::new(MemorySource::new());
    let spec = spec(&dataset, CAPACITY);
    let at_host = hosting(&host, spec.clone(), Source::Memory(Arc::clone(&memory))).await;
    for at in 0..20 {
        at_host.put(key(at), value(at)).await.unwrap();
    }
    let second = processes.onlooker(Who::Observer).await;
    let at_second = replica(&second, spec.clone()).await;
    let before = at_second.status().applied.unwrap();
    one_revision(&[&at_host, &at_second]);

    // The source was rebuilt from scratch: it is of another history, and holds
    // something else.
    memory.reinitialize();
    memory
        .submit(&ChangeRequest::one(Change::put(
            b"fresh",
            Bytes::from_static(b"1"),
        )))
        .unwrap();
    let fresh = memory.head().unwrap();
    assert_ne!(fresh.history, before.history);

    // Every view is loaded again from the new history.
    applied_everywhere(&[&at_second, &at_host], fresh).await;
    assert_eq!(
        at_second.entries().unwrap(),
        vec![Entry {
            key: b"fresh".to_vec(),
            value: Bytes::from_static(b"1"),
            cursor: Some(fresh),
        }]
    );
    one_revision(&[&at_host, &at_second]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_view_whose_first_host_is_gone_is_loaded_from_the_next_one() {
    let processes = Processes::start().await;
    let dataset = processes.dataset("example", "prices");
    let (store, stream) = Replaying::held();
    store.commit(Change::put(key(0), Bytes::from(value(0))));
    let store: Arc<dyn DatasetSource> = Arc::new(store);
    let spec = spec(&dataset, CAPACITY);
    let host = processes
        .process(Who::Admin, std::slice::from_ref(&dataset.source_name()))
        .await;
    let at_host = hosting(&host, spec.clone(), Source::Adapter(Arc::clone(&store))).await;

    // From now on nobody reads the changes of the store until they are let go.
    stream.close();
    let second = processes.onlooker(Who::Observer).await;
    // The second process resolves the host and begins to load from it. Its loading
    // waits for the changes after the snapshot, which are held.
    let at_second = second.runtime.attach(spec.clone(), None).await.unwrap();
    await_condition("the view is loading from the first host", SOON, || async {
        at_second.status().phase == CachePhase::CatchingUp
    })
    .await;

    // The first host is gone for good, in the middle of the loading.
    drop(at_host);
    drop(host);
    stream.release();
    await_condition("the view is interrupted", SOON, || async {
        at_second.status().phase == CachePhase::Interrupted(Interrupt::Disconnected)
    })
    .await;

    // Another process takes the source over. The view resolves it, and is loaded from
    // it: the host it had resolved is not asked again.
    let successor = processes
        .take_over(Who::Writer, &[dataset.source_name()], processes.any_way())
        .await;
    let at_successor = hosting(&successor, spec.clone(), Source::Adapter(store)).await;
    await_condition("the view is current", SOON, || async {
        at_second.status().phase == CachePhase::Ready
    })
    .await;
    one_revision(&[&at_successor, &at_second]);
    assert_eq!(at_second.entries().unwrap().len(), 1);
}
