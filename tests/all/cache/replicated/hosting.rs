//! A host serves a dataset from its own view, and says where only once that view is
//! loaded: a half-loaded view is reached by nobody.

use std::sync::Arc;

use bytes::Bytes;
use rgproc::cache::AttachError;
use rgproc::cache::CacheError;
use rgproc::cache::Change;
use rgproc::cache::ChangeRequest;
use rgproc::cache::MemorySource;
use rgproc::cache::Source;
use rgproc::server::state_machine::MemberPhase;

use crate::support::Processes;
use crate::support::SlowStore;
use crate::support::Who;

use super::setup::CAPACITY;
use super::setup::key;
use super::setup::soon;
use super::setup::spec;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_host_publishes_its_data_service_only_once_its_view_is_loaded() {
    let processes = Processes::start().await;
    let dataset = processes.dataset("example", "prices");
    let source_name = dataset.source_name();
    let (store, mut hold) = SlowStore::new();
    let host = processes
        .process(Who::Admin, std::slice::from_ref(&source_name))
        .await;
    let observer = processes.directory.client(Who::Observer);

    // The host loads its view from a store whose snapshots are held.
    hold.close();
    let (attached, ()) = tokio::join!(
        host.runtime.attach(
            spec(&dataset, CAPACITY),
            Some(Source::Adapter(Arc::new(store)))
        ),
        async {
            // The snapshot is held, so the view is still loading. The name is the
            // host's, but it says nowhere a data service listens.
            hold.snapshots_begun(1).await;
            assert!(observer.whereis(&source_name).await.unwrap().is_none());
            let loading = observer.inspect_name(&source_name).await.unwrap();
            assert_eq!(
                loading.view.names[0].members[0].phase,
                MemberPhase::Starting
            );
            hold.release();
        }
    );
    let at_host = attached.expect("the host loads its view");
    at_host
        .wait_ready(soon())
        .await
        .expect("the host has its view");

    // Loaded, the host says where its data service listens.
    let loaded = observer
        .whereis(&source_name)
        .await
        .unwrap()
        .expect("the host holds the name of the dataset");
    assert_eq!(loaded.endpoints.len(), 1);
    assert_eq!(loaded.endpoints[0].slot.to_string(), "data");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_host_whose_view_cannot_be_loaded_publishes_nothing() {
    let processes = Processes::start().await;
    let dataset = processes.dataset("example", "prices");
    let source_name = dataset.source_name();
    // The store holds a value of a hundred bytes. The host keeps forty for its view.
    let memory = Arc::new(MemorySource::new());
    memory
        .submit(&ChangeRequest::one(Change::put(
            key(0),
            Bytes::from(vec![b'v'; 100]),
        )))
        .unwrap();
    let host = processes
        .process(Who::Admin, std::slice::from_ref(&source_name))
        .await;

    // The host cannot hold the whole dataset. The attach says why it is not hosted, and
    // the name of the dataset says nowhere a data service listens.
    let refused = host
        .runtime
        .attach(spec(&dataset, 40), Some(Source::Memory(memory)))
        .await
        .unwrap_err();
    assert_eq!(refused, AttachError::Load(CacheError::Capacity));
    let observer = processes.directory.client(Who::Observer);
    assert!(observer.whereis(&source_name).await.unwrap().is_none());
    let starting = observer.inspect_name(&source_name).await.unwrap();
    assert_eq!(
        starting.view.names[0].members[0].phase,
        MemberPhase::Starting
    );
}
