//! A dataset whose keys are split into shards, each owned by the process that holds
//! the name of the shard.

mod boundaries;
mod slow_changes;

use std::collections::HashSet;
use std::sync::Arc;

use bytes::Bytes;
use rgproc::cache::Allowed;
use rgproc::cache::CacheError;
use rgproc::cache::CachePhase;
use rgproc::cache::Change;
use rgproc::cache::Commit;
use rgproc::cache::DatasetCache;
use rgproc::cache::DatasetId;
use rgproc::cache::DatasetSpec;
use rgproc::cache::Encoding;
use rgproc::cache::Interrupt;
use rgproc::cache::MAX_CHANGE_BYTES;
use rgproc::cache::MemorySource;
use rgproc::cache::ShardCount;
use rgproc::cache::ShardId;
use rgproc::cache::ShardLayout;
use rgproc::cache::Source;
use rgproc::client::LostReason;
use rgproc::id::Principal;
use sha2::Digest;
use sha2::Sha256;

use crate::support::CacheProcess;
use crate::support::GatedLoader;
use crate::support::MapLoader;
use crate::support::Processes;
use crate::support::ReplyBlackhole;
use crate::support::Way;
use crate::support::Who;

/// How many shards the datasets of these tests have.
const SHARDS: ShardCount = ShardCount::new(4);

/// How much a process keeps for a dataset.
const CAPACITY: usize = 1 << 20;

/// Everyone may read, and `writers` may change.
fn allowed(writers: &[Who]) -> Allowed {
    let principal = |who: &Who| Principal::parse(who.name()).expect("the names are valid");
    Allowed {
        readers: Who::all().iter().map(principal).collect(),
        writers: writers.iter().map(principal).collect(),
    }
}

fn spec(dataset: &DatasetId, writers: &[Who]) -> DatasetSpec {
    DatasetSpec::sharded(
        dataset.clone(),
        Encoding::parse("text").unwrap(),
        CAPACITY,
        SHARDS,
        allowed(writers),
    )
}

/// `how_many` keys that land in `shard`.
fn keys_in(shard: u32, how_many: usize) -> Vec<Vec<u8>> {
    let layout = ShardLayout::new(SHARDS);
    (0..)
        .map(|at| format!("key-{at}").into_bytes())
        .filter(|key| layout.shard_of(key).get() == shard)
        .take(how_many)
        .collect()
}

/// The process hosts its shards through a source in memory.
async fn hosting(process: &CacheProcess, spec: DatasetSpec) -> DatasetCache {
    process
        .runtime
        .attach(spec, Some(Source::Memory(Arc::new(MemorySource::new()))))
        .await
        .expect("the owner hosts the dataset")
}

/// The process owns no shard, and reads and changes the dataset where they are owned.
async fn owning_none(process: &CacheProcess, spec: DatasetSpec) -> DatasetCache {
    process
        .runtime
        .attach(spec, None)
        .await
        .expect("a process that owns nothing attaches")
}

#[test]
fn the_same_keys_land_in_the_same_shards_wherever_they_are_placed() {
    let here = ShardLayout::new(SHARDS);
    let there = ShardLayout::new(SHARDS);
    let keys: Vec<Vec<u8>> = (0..2000)
        .map(|at| format!("key-{at}").into_bytes())
        .collect();

    // The rule: the first eight bytes of the SHA-256 of the key, read as a big-endian
    // number, modulo the shard count.
    for key in &keys {
        let digest = Sha256::digest(key);
        let first: [u8; 8] = digest[..8].try_into().unwrap();
        let expected = (u64::from_be_bytes(first) % u64::from(SHARDS.get())) as u32;
        assert_eq!(here.shard_of(key).get(), expected);
        assert_eq!(
            there.shard_of(key).get(),
            expected,
            "the same rule everywhere"
        );
    }
    // The keys are spread over the shards.
    let used: HashSet<ShardId> = keys.iter().map(|key| here.shard_of(key)).collect();
    assert_eq!(used.len(), SHARDS.get() as usize);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_owner_reads_and_changes_its_shards_here_and_another_process_does_so_there() {
    let processes = Processes::start().await;
    let dataset = processes.dataset("example", "prices");
    let names = [0, 1].map(|shard| dataset.shard_name(ShardId::new(shard)));
    let owner = processes.process(Who::Admin, &names).await;
    let other = processes.onlooker(Who::Observer).await;
    let spec = spec(&dataset, &Who::all());
    let owned = hosting(&owner, spec.clone()).await;
    let none = owning_none(&other, spec).await;

    // The owner sets a key of each of its shards, and reads them here: nothing
    // leaves the process for that.
    let (zero, one) = (keys_in(0, 1).pop().unwrap(), keys_in(1, 1).pop().unwrap());
    owned.put(zero.clone(), b"zero".to_vec()).await.unwrap();
    owned.put(one.clone(), b"one".to_vec()).await.unwrap();
    let sent = owned.status().traffic;
    assert_eq!(
        owned.get(&zero).await.unwrap().as_deref(),
        Some(&b"zero"[..])
    );
    assert_eq!(owned.get(&one).await.unwrap().as_deref(), Some(&b"one"[..]));
    assert_eq!(owned.status().traffic, sent);
    assert_eq!(owned.status().received.calls(), 0);

    // Another process reads a key where its shard is owned, and changes one there.
    assert_eq!(
        none.get(&zero).await.unwrap().as_deref(),
        Some(&b"zero"[..])
    );
    assert_eq!(none.status().traffic.read, 1);
    assert_eq!(owned.status().received.read, 1);
    let receipt = none
        .put(one.clone(), b"changed there".to_vec())
        .await
        .unwrap();
    assert_eq!(receipt.commit, Commit::Cache);
    assert_eq!(none.status().traffic.write, 1);
    assert_eq!(owned.status().received.write, 1);
    assert_eq!(
        owned.get(&one).await.unwrap().as_deref(),
        Some(&b"changed there"[..])
    );
    // The other process holds nothing of the shard: its own view stays empty.
    assert!(none.entries().unwrap().is_empty());

    // A shard nobody owns has nobody to ask.
    let nowhere = none.get(&keys_in(2, 1).pop().unwrap()).await;
    assert!(
        matches!(&nowhere, Err(CacheError::Unavailable(reason)) if reason.contains("no ready holder")),
        "{nowhere:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_change_stays_within_one_shard() {
    let processes = Processes::start().await;
    let dataset = processes.dataset("example", "prices");
    let names = [0, 1].map(|shard| dataset.shard_name(ShardId::new(shard)));
    let owner = processes.process(Who::Admin, &names).await;
    let owned = hosting(&owner, spec(&dataset, &Who::all())).await;
    let same_shard = keys_in(0, 2);
    let (first, second) = (same_shard[0].clone(), same_shard[1].clone());
    let other_shard = keys_in(1, 1).pop().unwrap();

    // Two keys of one shard change together.
    owned
        .write([
            Change::put(first.clone(), Bytes::from_static(b"a")),
            Change::put(second.clone(), Bytes::from_static(b"b")),
        ])
        .await
        .unwrap();
    assert_eq!(
        owned.get(&second).await.unwrap().as_deref(),
        Some(&b"b"[..])
    );

    // Keys of two shards do not: that is for the store behind the dataset.
    let apart = owned
        .write([
            Change::put(first, Bytes::from_static(b"a")),
            Change::put(other_shard, Bytes::from_static(b"b")),
        ])
        .await;
    assert!(matches!(apart, Err(CacheError::AcrossShards)));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_process_that_may_not_change_the_dataset_is_refused_by_the_owner() {
    let processes = Processes::start().await;
    let dataset = processes.dataset("example", "prices");
    let names = [dataset.shard_name(ShardId::new(0))];
    let owner = processes.process(Who::Admin, &names).await;
    let other = processes.onlooker(Who::Observer).await;
    let spec = spec(&dataset, &[Who::Admin]);
    let owned = hosting(&owner, spec.clone()).await;
    let none = owning_none(&other, spec).await;
    let key = keys_in(0, 1).pop().unwrap();
    owned.put(key.clone(), b"kept".to_vec()).await.unwrap();

    // Reading is allowed, and is answered by the owner.
    assert_eq!(none.get(&key).await.unwrap().as_deref(), Some(&b"kept"[..]));
    // Changing is not: the owner refuses it before anything is committed.
    assert_eq!(
        none.put(key.clone(), b"not allowed".to_vec()).await,
        Err(CacheError::NotPermitted)
    );
    assert_eq!(
        owned.get(&key).await.unwrap().as_deref(),
        Some(&b"kept"[..])
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_owner_that_lost_its_name_stops_serving_and_the_next_owner_refuses_its_activation() {
    let processes = Processes::start().await;
    let dataset = processes.dataset("example", "prices");
    let name = dataset.shard_name(ShardId::new(0));
    let key = keys_in(0, 1).pop().unwrap();
    let spec = spec(&dataset, &Who::all());

    // The first owner reaches the directory through a proxy, and serves the data
    // channel on an address the next owner takes over together with the name.
    let directory = processes.directory.await_leader().await;
    let proxy = ReplyBlackhole::start(processes.directory.voter(directory.get()).client_addr());
    let way = processes.through(&proxy.address);
    let listen = way.listen.clone();
    let first = processes
        .launch(Who::Admin, std::slice::from_ref(&name), way)
        .await;
    let first_boot = first.registration().boot();
    let first_owned = hosting(&first, spec.clone()).await;
    // Two other processes, which own no shard. The second of them resolves the first
    // owner once and keeps that in mind: it is the one that asks for it later.
    let other = processes.onlooker(Who::Observer).await;
    let none = owning_none(&other, spec.clone()).await;
    let elsewhere = processes.onlooker(Who::Worker).await;
    let late = owning_none(&elsewhere, spec.clone()).await;
    first_owned
        .put(key.clone(), b"from the first owner".to_vec())
        .await
        .unwrap();
    assert_eq!(
        none.get(&key).await.unwrap().as_deref(),
        Some(&b"from the first owner"[..])
    );
    assert_eq!(
        late.get(&key).await.unwrap().as_deref(),
        Some(&b"from the first owner"[..])
    );
    let sent_by_late = late.status().traffic;

    // The first owner is cut off from the directory. It notices on its own clock that
    // it lost the name, and stops serving the shard: to another process, and to its
    // own.
    proxy.discard_every_reply();
    assert_eq!(
        first.registration().ownership().lost().await,
        LostReason::LeaseExpired
    );
    let refused = none.put(key.clone(), b"too late".to_vec()).await;
    assert!(
        matches!(&refused, Err(CacheError::Unavailable(reason)) if reason.contains("does not hold the name")),
        "{refused:?}"
    );
    assert_eq!(
        first_owned.put(key.clone(), b"alone".to_vec()).await,
        Err(CacheError::Interrupted(Interrupt::NotHeld))
    );
    assert_eq!(
        first_owned.get(&key).await,
        Err(CacheError::Interrupted(Interrupt::NotHeld))
    );
    // The owner says of itself that it holds nothing of the dataset any more: a caller
    // that asks its status learns it, and nothing is read from its view, as it is or
    // not.
    assert_eq!(
        first_owned.status().phase,
        CachePhase::Interrupted(Interrupt::NotHeld)
    );
    assert_eq!(
        first_owned.entries(),
        Err(CacheError::Interrupted(Interrupt::NotHeld))
    );
    assert_eq!(
        first_owned.get_stale(&key),
        Err(CacheError::Interrupted(Interrupt::NotHeld))
    );

    // The first owner is gone for good. The directory takes the name back, and the
    // next owner takes it over, serving on the address the first one did.
    drop(first_owned);
    drop(first);
    let any = processes.any_way();
    let way = Way {
        listen,
        seeds: any.seeds,
    };
    let second = processes
        .take_over(Who::Writer, std::slice::from_ref(&name), way)
        .await;
    let second_owned = hosting(&second, spec).await;

    // The other process that asks first still means the first owner, which it
    // resolved when the name was held there. The next owner refuses that activation,
    // the name is resolved again, and the request is taken: two are sent, one is
    // taken.
    let receipt = late
        .put(key.clone(), b"from the second owner".to_vec())
        .await;
    assert!(receipt.is_ok(), "{receipt:?}");
    assert_eq!(late.status().traffic.write, sent_by_late.write + 2);
    assert_eq!(second_owned.status().received.write, 1);
    assert_eq!(
        second_owned.get(&key).await.unwrap().as_deref(),
        Some(&b"from the second owner"[..])
    );
    assert_ne!(first_boot, second.registration().boot());
    // Nothing of what the first owner committed is at the next one: a shard that is
    // held in memory is cold when its owner changes.
    assert_eq!(none.get(&keys_in(0, 2).pop().unwrap()).await.unwrap(), None);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_backfill_that_arrives_late_does_not_overwrite_a_change_or_bring_a_removed_key_back() {
    let processes = Processes::start().await;
    let prices = processes.dataset("example", "prices");
    let removed = processes.dataset("example", "removed");
    let key = keys_in(0, 1).pop().unwrap();
    let other = processes.onlooker(Who::Observer).await;

    // An owner that fills its shard on demand from a store whose reads take their
    // time. Another process asks for a key the owner does not hold: the owner begins
    // to read it from the store, and the owner sets the key meanwhile.
    let (loader, mut gate) = GatedLoader::new([(key.clone(), Bytes::from_static(b"old"))]);
    let owner = processes
        .process(Who::Admin, &[prices.shard_name(ShardId::new(0))])
        .await;
    let owned = owner
        .runtime
        .attach(
            spec(&prices, &Who::all()),
            Some(Source::OnDemand(Arc::new(loader))),
        )
        .await
        .unwrap();
    let none = owning_none(&other, spec(&prices, &Who::all())).await;
    let reading = {
        let none = none.clone();
        let key = key.clone();
        tokio::spawn(async move { none.get(&key).await })
    };
    gate.reads_begun(1).await;
    owned.put(key.clone(), b"new".to_vec()).await.unwrap();
    gate.open();
    assert_eq!(
        reading.await.unwrap().unwrap(),
        Some(Bytes::from_static(b"new"))
    );
    assert_eq!(owned.get(&key).await.unwrap().as_deref(), Some(&b"new"[..]));

    // A key that the owner removes while it is being read for a caller is not
    // brought back by the read.
    let (loader, mut gate) = GatedLoader::new([(key.clone(), Bytes::from_static(b"old"))]);
    let owner = processes
        .process(Who::Writer, &[removed.shard_name(ShardId::new(0))])
        .await;
    let owned = owner
        .runtime
        .attach(
            spec(&removed, &Who::all()),
            Some(Source::OnDemand(Arc::new(loader))),
        )
        .await
        .unwrap();
    let none = owning_none(&other, spec(&removed, &Who::all())).await;
    let reading = {
        let none = none.clone();
        let key = key.clone();
        tokio::spawn(async move { none.get(&key).await })
    };
    gate.reads_begun(1).await;
    owned.put(key.clone(), b"kept".to_vec()).await.unwrap();
    owned.delete(key.clone()).await.unwrap();
    gate.open();
    assert_eq!(reading.await.unwrap().unwrap(), None);
    assert_eq!(owned.get(&key).await.unwrap(), None);
    assert_eq!(none.get(&key).await.unwrap(), None);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cold_shard_is_filled_again_from_the_store_by_its_new_owner() {
    let processes = Processes::start().await;
    let dataset = processes.dataset("example", "prices");
    let names = [dataset.shard_name(ShardId::new(0))];
    let key = keys_in(0, 1).pop().unwrap();
    let store = MapLoader::new();
    store.set(&key, b"kept in the store");
    let owner = processes.process(Who::Admin, &names).await;
    let owned = owner
        .runtime
        .attach(
            spec(&dataset, &Who::all()),
            Some(Source::OnDemand(Arc::new(store.clone()))),
        )
        .await
        .unwrap();

    // The owner holds nothing for the key yet, and the store has it.
    assert_eq!(store.reads(), 0);
    assert_eq!(
        owned.get(&key).await.unwrap().as_deref(),
        Some(&b"kept in the store"[..])
    );
    assert_eq!(store.reads(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_change_too_large_for_the_data_channel_is_not_sent() {
    let processes = Processes::start().await;
    let dataset = processes.dataset("example", "prices");
    let name = dataset.shard_name(ShardId::new(0));
    let key = keys_in(0, 1).pop().unwrap();
    let spec = spec(&dataset, &Who::all());
    let owner = processes
        .process(Who::Admin, std::slice::from_ref(&name))
        .await;
    let at_owner = hosting(&owner, spec.clone()).await;
    let other = processes.onlooker(Who::Observer).await;
    let at_other = owning_none(&other, spec).await;

    // A change larger than the channel carries is refused where it is made, before a
    // request is counted or a connection is spent on it.
    let too_large = vec![b'v'; MAX_CHANGE_BYTES + 1];
    let sent = at_other.status().traffic.write;
    // It is said as too large, which sending again does not help, and not as a
    // failure of the source that it is.
    assert_eq!(
        at_other.put(key.clone(), too_large).await,
        Err(CacheError::TooLarge)
    );
    // More changes in one request than a host takes in at once, small as the request
    // is: not sent either, and said the same.
    assert_eq!(
        at_other
            .write((0..=65_536).map(|_| Change::delete(key.clone())))
            .await,
        Err(CacheError::TooLarge)
    );
    assert_eq!(at_other.status().traffic.write, sent);
    assert_eq!(at_owner.status().received.write, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dataset_hosted_by_this_process_is_opened_once_however_many_attach_at_once() {
    let processes = Processes::start().await;
    let dataset = processes.dataset("example", "prices");
    let names: Vec<_> = (0..SHARDS.get())
        .map(|shard| dataset.shard_name(ShardId::new(shard)))
        .collect();
    let spec = spec(&dataset, &Who::all());
    let owner = processes.process(Who::Admin, &names).await;
    let of_process = || Some(Source::Memory(Arc::new(MemorySource::new())));

    // Three callers attach the dataset this process hosts at the same time. Each gets
    // a handle: had each opened the dataset, the second would have found the name
    // taken by the data service of the first.
    let (first, second, third) = tokio::join!(
        owner.runtime.attach(spec.clone(), of_process()),
        owner.runtime.attach(spec.clone(), of_process()),
        owner.runtime.attach(spec.clone(), of_process()),
    );
    let (first, second, third) = (first.unwrap(), second.unwrap(), third.unwrap());
    assert_eq!(owner.runtime.len(), 1);

    // One view, which every caller shares.
    first.put(b"k", b"v".to_vec()).await.unwrap();
    assert_eq!(second.get(b"k").await.unwrap().as_deref(), Some(&b"v"[..]));
    assert_eq!(third.status().applied, first.status().applied);
}
