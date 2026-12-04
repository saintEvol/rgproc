//! A view keeps continuity with its source: a change that comes again, one it
//! misses, and a source that goes away and comes back.

use std::sync::Arc;

use bytes::Bytes;
use rgproc::cache::CacheError;
use rgproc::cache::CachePhase;
use rgproc::cache::Change;
use rgproc::cache::ChangeRequest;
use rgproc::cache::DatasetSource;
use rgproc::cache::Interrupt;
use rgproc::cache::Source;

use crate::support::CountingSource;
use crate::support::Fault;
use crate::support::Processes;
use crate::support::Replaying;
use crate::support::Who;
use crate::support::await_condition;

use super::setup::CAPACITY;
use super::setup::SOON;
use super::setup::applied_everywhere;
use super::setup::hosting;
use super::setup::key;
use super::setup::one_revision;
use super::setup::replica;
use super::setup::spec;
use super::setup::value;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_change_that_comes_again_changes_nothing() {
    let processes = Processes::start().await;
    let dataset = processes.dataset("example", "prices");
    let host = processes
        .process(Who::Admin, std::slice::from_ref(&dataset.source_name()))
        .await;
    let store = Arc::new(Replaying::new(Fault::RepeatEach));
    let spec = spec(&dataset, CAPACITY);
    let at_host = hosting(&host, spec.clone(), Source::Adapter(store)).await;
    for at in 0..40 {
        at_host.put(key(at), value(at)).await.unwrap();
    }
    let second = processes.onlooker(Who::Observer).await;
    let at_second = replica(&second, spec.clone()).await;

    // Every change is answered twice, to every view. A view that already has a
    // change takes nothing from reading it again.
    one_revision(&[&at_host, &at_second]);
    assert_eq!(at_second.entries().unwrap().len(), 40);
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_change_that_a_view_misses_does_not_make_it_skip_ahead() {
    let processes = Processes::start().await;
    let dataset = processes.dataset("example", "prices");
    let (store, hold) = Replaying::with_hold(Fault::SkipOne);
    let store = Arc::new(store);
    store.commit(Change::put(key(0), Bytes::from(value(0))));
    store.commit(Change::put(key(1), Bytes::from(value(1))));
    let host = processes
        .process(Who::Admin, std::slice::from_ref(&dataset.source_name()))
        .await;
    let second = processes.onlooker(Who::Observer).await;
    let spec = spec(&dataset, CAPACITY);
    let at_host = hosting(&host, spec.clone(), Source::Adapter(store.clone())).await;
    let at_second = replica(&second, spec.clone()).await;
    one_revision(&[&at_host, &at_second]);

    // While nobody can read the changes of the store, two are committed to it.
    hold.close();
    store.commit(Change::put(key(2), Bytes::from(value(2))));
    store.commit(Change::put(key(3), Bytes::from(value(3))));
    hold.release();

    // The first reading of them leaves the first out. A view that reads so does not
    // take the second and go on: it ends in the state the store is in.
    await_condition("the fault is played", SOON, || async { store.played() }).await;
    let head = DatasetSource::head(store.as_ref()).await.unwrap();
    applied_everywhere(&[&at_host, &at_second], head).await;
    one_revision(&[&at_host, &at_second]);
    assert_eq!(at_second.entries().unwrap().len(), 4);
    assert_eq!(
        at_second.get(&key(2)).await.unwrap().as_deref(),
        Some(value(2).as_slice())
    );
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_view_that_lost_its_source_says_so_until_a_source_is_back() {
    let processes = Processes::start().await;
    let dataset = processes.dataset("example", "prices");
    let source_name = dataset.source_name();
    let source = CountingSource::new().shared();
    let spec = spec(&dataset, CAPACITY);
    let host = processes
        .process(Who::Admin, std::slice::from_ref(&source_name))
        .await;
    let at_host = hosting(&host, spec.clone(), Source::Adapter(source.clone())).await;
    for at in 0..5 {
        at_host.put(key(at), value(at)).await.unwrap();
    }
    let second = processes.onlooker(Who::Observer).await;
    let at_second = replica(&second, spec.clone()).await;
    let held = at_second.entries().unwrap();
    // Each of the two views was loaded from the source once.
    assert_eq!(source.snapshots_opened(), 2);

    // The process that hosts the source is gone.
    drop(at_host);
    drop(host);
    await_condition("the view is interrupted", SOON, || async {
        at_second.status().phase == CachePhase::Interrupted(Interrupt::Disconnected)
    })
    .await;
    assert_eq!(
        at_second.get(&key(0)).await,
        Err(CacheError::Interrupted(Interrupt::Disconnected))
    );
    // A caller that accepts a view that may be old gets the last complete one.
    assert_eq!(
        at_second.get_stale(&key(0)).unwrap().value.as_deref(),
        Some(value(0).as_slice())
    );
    assert_eq!(at_second.entries().unwrap(), held);

    // A change is committed to the dataset while the process is cut off from it.
    source
        .submit(ChangeRequest::one(Change::put(key(9), value(9))))
        .await
        .expect("the source commits it");

    // Another process takes the source over, with what the source still holds. Its
    // own view is the third one loaded from the source.
    let successor = processes
        .take_over(Who::Writer, &[source_name], processes.any_way())
        .await;
    let at_successor = hosting(&successor, spec.clone(), Source::Adapter(source.clone())).await;
    assert_eq!(source.snapshots_opened(), 3);
    await_condition("the view is current again", SOON, || async {
        at_second.status().phase == CachePhase::Ready
    })
    .await;
    // It continued from where it was: what was committed while it was cut off is in
    // the view, and no snapshot was opened for it.
    assert_eq!(
        at_second.get(&key(9)).await.unwrap().as_deref(),
        Some(value(9).as_slice())
    );
    assert_eq!(
        source.snapshots_opened(),
        3,
        "the view read what it missed and was not loaded again"
    );
    // It takes the next change.
    let next = at_successor.put(key(5), value(5)).await.unwrap();
    applied_everywhere(&[&at_second], next.cursor).await;
    one_revision(&[&at_successor, &at_second]);
    assert_eq!(at_second.entries().unwrap().len(), 7);
}
