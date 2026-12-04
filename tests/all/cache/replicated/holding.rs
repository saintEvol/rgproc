//! Every process holds the whole dataset, reads it from its own memory, and sees a
//! change of several keys whole.

use std::sync::Arc;

use bytes::Bytes;
use rgproc::cache::Change;
use rgproc::cache::Commit;
use rgproc::cache::DatasetCache;
use rgproc::cache::DatasetSource;
use rgproc::cache::MemorySource;
use rgproc::cache::Source;
use rgproc::cache::Traffic;

use crate::support::CountingSource;
use crate::support::Processes;
use crate::support::Who;

use super::setup::CAPACITY;
use super::setup::applied_everywhere;
use super::setup::hosting;
use super::setup::key;
use super::setup::one_revision;
use super::setup::replica;
use super::setup::spec;
use super::setup::value;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_process_holds_every_key_and_a_change_from_any_of_them_reaches_all() {
    let processes = Processes::start().await;
    let dataset = processes.dataset("example", "prices");
    let host = processes
        .process(Who::Admin, std::slice::from_ref(&dataset.source_name()))
        .await;
    let second = processes.onlooker(Who::Observer).await;
    let third = processes.onlooker(Who::Writer).await;
    let spec = spec(&dataset, CAPACITY);
    let at_host = hosting(
        &host,
        spec.clone(),
        Source::Memory(Arc::new(MemorySource::new())),
    )
    .await;

    // The host fills the dataset before the others attach. They load every key.
    for at in 0..100 {
        at_host.put(key(at), value(at)).await.unwrap();
    }
    let at_second = replica(&second, spec.clone()).await;
    let at_third = replica(&third, spec.clone()).await;
    let views = [&at_host, &at_second, &at_third];
    assert_eq!(at_host.entries().unwrap().len(), 100);
    assert_eq!(at_second.entries().unwrap().len(), 100);
    assert_eq!(at_third.entries().unwrap().len(), 100);
    one_revision(&views);

    // A change from any of them reaches all of them, once each waited for it.
    let added = at_second
        .put(b"from-second", b"yes".to_vec())
        .await
        .unwrap();
    assert_eq!(added.commit, Commit::Cache);
    applied_everywhere(&views, added.cursor).await;
    let removed = at_third.delete(key(0)).await.unwrap();
    applied_everywhere(&views, removed.cursor).await;
    one_revision(&views);
    assert!(at_host.get(&key(0)).await.unwrap().is_none());
    assert_eq!(
        at_third.get(b"from-second").await.unwrap().as_deref(),
        Some(&b"yes"[..])
    );

    // A step of two keys is seen whole by a reader in another process: never one key
    // of the step with the other as it was before.
    let reader = {
        let at_second = at_second.clone();
        tokio::spawn(async move {
            for _ in 0..400 {
                let read = at_second.get_many(&[b"a", b"b"]).await.unwrap();
                assert_eq!(read.values[0], read.values[1], "one step at a time");
            }
        })
    };
    for step in 0..400 {
        let text = Bytes::from(format!("{step}"));
        at_host
            .write([Change::put(b"a", text.clone()), Change::put(b"b", text)])
            .await
            .unwrap();
        tokio::task::yield_now().await;
    }
    reader.await.unwrap();
    applied_everywhere(&views, at_host.status().applied.unwrap()).await;
    one_revision(&views);

    // A process that starts again loads the dataset as it is.
    drop(at_second);
    drop(second);
    let again = processes.onlooker(Who::Worker).await;
    let at_again = replica(&again, spec.clone()).await;
    one_revision(&[&at_host, &at_again]);
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reads_of_a_ready_view_send_nothing_on_the_data_channel() {
    let processes = Processes::start().await;
    let dataset = processes.dataset("example", "prices");
    let host = processes
        .process(Who::Admin, std::slice::from_ref(&dataset.source_name()))
        .await;
    let second = processes.onlooker(Who::Observer).await;
    let third = processes.onlooker(Who::Writer).await;
    let spec = spec(&dataset, CAPACITY);
    let at_host = hosting(
        &host,
        spec.clone(),
        Source::Memory(Arc::new(MemorySource::new())),
    )
    .await;
    for at in 0..100 {
        at_host.put(key(at), value(at)).await.unwrap();
    }
    let at_second = replica(&second, spec.clone()).await;
    let at_third = replica(&third, spec.clone()).await;
    let views = [&at_host, &at_second, &at_third];
    one_revision(&views);

    // Every view reads keys it holds and keys that are known to be missing.
    let sent: Vec<Traffic> = views.iter().map(|view| view.status().traffic).collect();
    let received = at_host.status().received;
    for _ in 0..200 {
        for at in 0..100 {
            assert_eq!(
                views[at % 3].get(&key(at)).await.unwrap().as_deref(),
                Some(value(at).as_slice()),
                "a hit comes from the view itself"
            );
        }
        for view in &views {
            assert_eq!(view.get(b"no-such-key").await.unwrap(), None);
        }
    }

    for (at, view) in views.iter().enumerate() {
        let traffic = view.status().traffic;
        assert_eq!(traffic.read, sent[at].read, "a read sends nothing");
        assert_eq!(traffic.write, sent[at].write, "a read changes nothing");
    }
    // The host that holds the source received no read either: nothing was asked of it.
    assert_eq!(at_host.status().received.read, received.read);
    assert_eq!(at_host.status().received.calls(), received.calls());
}
/// Read three keys together, again and again, and count the reads that saw a change
/// of the three half applied.
///
/// The three keys are always set together, to the same value. A read that comes back
/// with values that differ saw one revision in some keys and another in the rest.
async fn read_together(view: DatasetCache, stop: Arc<std::sync::atomic::AtomicBool>) -> (u64, u64) {
    let keys: Vec<Vec<u8>> = (0..3).map(key).collect();
    let keys: Vec<&[u8]> = keys.iter().map(|key| key.as_slice()).collect();
    let mut reads = 0;
    let mut half = 0;
    while !stop.load(std::sync::atomic::Ordering::Relaxed) {
        let set = view.get_many(&keys).await.expect("the view is ready");
        reads += 1;
        let first = set.values[0].as_deref();
        if set.values.iter().any(|value| value.as_deref() != first) {
            half += 1;
        }
        // Let the other tasks of the process run: the view this reads is kept current
        // by one of them.
        tokio::task::yield_now().await;
    }
    (reads, half)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_change_of_several_keys_is_seen_whole_or_not_at_all() {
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
    let second = processes.onlooker(Who::Observer).await;
    let at_second = replica(&second, spec(&dataset, CAPACITY)).await;
    // The three keys start out equal, as every change below leaves them.
    let first = at_host
        .write((0..3).map(|at| Change::put(key(at), "together-start")))
        .await
        .unwrap();
    applied_everywhere(&[&at_second], first.cursor).await;
    // The read of several keys says at which cursor it read them.
    let keys: Vec<Vec<u8>> = (0..3).map(key).collect();
    let keys: Vec<&[u8]> = keys.iter().map(|key| key.as_slice()).collect();
    let set = at_second.get_many(&keys).await.unwrap();
    assert_eq!(set.cursor, Some(first.cursor));

    // A reader of the second process reads the three keys together, again and again,
    // while the host changes the three together, time after time.
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let reading = tokio::spawn(read_together(at_second.clone(), Arc::clone(&stop)));
    let rounds = 400u32;
    for round in 0..rounds {
        let all = format!("together-{round}").into_bytes();
        let changed = at_host
            .write((0..3).map(|at| Change::put(key(at), all.clone())))
            .await
            .unwrap();
        applied_everywhere(&[&at_second], changed.cursor).await;
    }
    let last = at_host.status().applied;
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    let (reads, half) = reading.await.unwrap();

    // Every read saw the three keys as they were together, before a change or after it.
    assert!(reads > 0, "the reader read while the keys changed");
    assert_eq!(half, 0, "of {reads} reads");
    assert_eq!(at_second.status().applied, last);
    one_revision(&[&at_host, &at_second]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_host_of_the_whole_dataset_asks_nothing_for_a_key_it_lacks() {
    let processes = Processes::start().await;
    let dataset = processes.dataset("example", "prices");
    let source = CountingSource::new().shared();
    let behind: Arc<dyn DatasetSource> = source.clone();
    let host = processes
        .process(Who::Admin, std::slice::from_ref(&dataset.source_name()))
        .await;
    let at_host = hosting(&host, spec(&dataset, CAPACITY), Source::Adapter(behind)).await;
    at_host.put(key(0), value(0)).await.unwrap();

    // The view of the host is the whole dataset, whatever is behind the dataset: a key
    // it lacks is one the dataset lacks, and is not read from behind it.
    assert_eq!(at_host.get(&key(7)).await.unwrap(), None);
    assert_eq!(
        at_host.get(&key(0)).await.unwrap().as_deref(),
        Some(value(0).as_slice())
    );
    assert_eq!(source.keys_loaded(), 0);
}
