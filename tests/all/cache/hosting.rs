//! Hosting a dataset from a process. An opening that does not complete takes back what
//! it published: a name whose data slot points at a service that does not run could not
//! be hosted again for as long as the session holds it.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use rgproc::cache::Allowed;
use rgproc::cache::CacheRuntime;
use rgproc::cache::Cluster;
use rgproc::cache::DatasetSpec;
use rgproc::cache::Encoding;
use rgproc::cache::MemorySource;
use rgproc::cache::ShardCount;
use rgproc::cache::ShardId;
use rgproc::cache::Source;
use rgproc::client::DirectoryClient;
use rgproc::id::BootId;
use rgproc::id::Principal;
use rgproc::resource::Claim;
use rgproc::resource::ResourceName;

use crate::support::Processes;
use crate::support::ReplyBlackhole;
use crate::support::Who;
use crate::support::await_condition;

/// How long a state of the directory is waited for.
const SOON: Duration = Duration::from_secs(10);

/// A sharded dataset of two shards that everyone may read and change, of which a
/// process keeps a megabyte.
fn spec(dataset: &rgproc::cache::DatasetId) -> DatasetSpec {
    let everyone: BTreeSet<Principal> = Who::all()
        .iter()
        .map(|who| Principal::parse(who.name()).expect("the names are valid"))
        .collect();
    DatasetSpec::sharded(
        dataset.clone(),
        Encoding::parse("text").unwrap(),
        1 << 20,
        ShardCount::new(2),
        Allowed {
            readers: everyone.clone(),
            writers: everyone,
        },
    )
}

/// How many endpoints the directory holds for `name`: none when the name is held by
/// nobody who is ready.
async fn endpoints_of(observer: &DirectoryClient, name: &ResourceName) -> usize {
    match observer.whereis(name).await {
        Ok(Some(located)) => located.endpoints.len(),
        Ok(None) => 0,
        Err(error) => panic!("{name} cannot be looked up: {error}"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_opening_given_up_while_it_publishes_takes_back_what_it_published() {
    let processes = Processes::start().await;
    let dataset = processes.dataset("example", "prices");
    let first = dataset.shard_name(ShardId::new(0));
    let second = dataset.shard_name(ShardId::new(1));
    let spec = spec(&dataset);

    // The host holds both shards, and reaches the directory through one proxy.
    let directory = processes.directory.await_leader().await;
    let proxy = ReplyBlackhole::start(processes.directory.voter(directory.get()).client_addr());
    let host = processes
        .launch(
            Who::Admin,
            &[first.clone(), second.clone()],
            processes.through(&proxy.address),
        )
        .await;
    let observer = processes.directory.client(Who::Observer);

    // No reply of the directory reaches the host any more. It opens the dataset: the
    // directory applies the endpoint for both names. The reply is lost, so the
    // opening remains pending.
    proxy.discard_every_reply();
    let mut published = tokio::spawn({
        let observer = observer.clone();
        let first = first.clone();
        async move {
            await_condition("the first name is published", SOON, || {
                let observer = &observer;
                let first = &first;
                async { endpoints_of(observer, first).await == 1 }
            })
            .await;
        }
    });
    {
        let opening = host.runtime.attach(
            spec.clone(),
            Some(Source::Memory(Arc::new(MemorySource::new()))),
        );
        tokio::pin!(opening);
        tokio::select! {
            opened = &mut opening => panic!("the opening ended without a reply: {opened:?}"),
            published = &mut published => published.expect("the name was looked up"),
        }
        assert_eq!(
            endpoints_of(&observer, &second).await,
            1,
            "both names are published in one command"
        );
        // The caller gives the opening up.
    }

    // The directory answers again. What the opening published is taken back: the first
    // and second names both leave the ready routing view.
    proxy.restore();
    await_condition("the publication is taken back", SOON, || {
        let observer = &observer;
        let first = &first;
        async { endpoints_of(observer, first).await == 0 }
    })
    .await;
    assert_eq!(endpoints_of(&observer, &second).await, 0);

    // So the names can be hosted again, and the hosting is whole this time.
    let hosted = host
        .runtime
        .attach(spec, Some(Source::Memory(Arc::new(MemorySource::new()))))
        .await
        .expect("the names take the data service again");
    hosted
        .wait_ready(std::time::Instant::now() + SOON)
        .await
        .expect("the view of the host is ready");
    for name in [&first, &second] {
        assert_eq!(endpoints_of(&observer, name).await, 1);
    }
}

#[tokio::test]
async fn cache_attachment_publishes_a_ready_endpoint_under_a_starting_claim() {
    let processes = Processes::start().await;
    let dataset = processes.dataset("example", "prices");
    let shard = dataset.shard_name(ShardId::new(0));
    let host = processes
        .process(Who::Writer, std::slice::from_ref(&shard))
        .await;
    let observer = processes.directory.client(Who::Observer);
    assert!(observer.whereis(&shard).await.unwrap().is_none());

    let _view = host.runtime.attach(spec(&dataset), memory()).await.unwrap();
    let located = observer
        .whereis(&shard)
        .await
        .unwrap()
        .expect("the data listener is ready");
    assert_eq!(located.endpoints.len(), 1);
    assert_eq!(located.endpoints[0].slot.as_str(), "data");
}

#[tokio::test]
async fn stopping_a_cache_host_allows_immediate_reattachment_on_the_same_claim() {
    let processes = Processes::start().await;
    let directory = &processes.directory;
    let writer = directory.client(Who::Writer);
    let dataset = processes.dataset("example", "prices");
    let shard = dataset.shard_name(ShardId::new(0));
    let registration = writer
        .register(BootId::mint(), [Claim::exclusive(&shard)])
        .await
        .unwrap();
    let config = Cluster::new(
        writer.clone(),
        Some(registration.clone()),
        directory.principals().channel(Who::Writer),
        directory.principals().known(),
    );
    let first = {
        let runtime = CacheRuntime::in_cluster(config.clone());
        let _view = runtime.attach(spec(&dataset), memory()).await.unwrap();
        writer.whereis(&shard).await.unwrap().unwrap().endpoints[0].target
    };
    {
        let runtime = CacheRuntime::in_cluster(config);
        let _view = runtime.attach(spec(&dataset), memory()).await.unwrap();
        let latest = writer.whereis(&shard).await.unwrap().unwrap();
        assert_eq!(latest.session, registration.session());
        assert_ne!(latest.endpoints[0].target, first);
    }
    await_condition("the dropped host disappears from routing", SOON, || async {
        matches!(writer.whereis(&shard).await, Ok(None))
    })
    .await;
}

fn memory() -> Option<Source> {
    Some(Source::Memory(Arc::new(MemorySource::new())))
}
