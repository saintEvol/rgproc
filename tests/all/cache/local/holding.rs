//! What a process holds of a dataset that lives in it alone, and how the callers of
//! the process share it.

use super::setup::CAPACITY;
use super::setup::local;

use std::sync::Arc;

use bytes::Bytes;
use rgproc::cache::AttachError;
use rgproc::cache::CachePhase;
use rgproc::cache::CacheRuntime;
use rgproc::cache::Change;
use rgproc::cache::Commit;
use rgproc::cache::DatasetId;
use rgproc::cache::DatasetSpec;
use rgproc::cache::Encoding;
use rgproc::cache::ShardCount;

#[tokio::test]
async fn a_local_dataset_holds_what_this_process_puts_into_it() {
    let runtime = CacheRuntime::new();
    let cache = runtime
        .attach(local("example", "greeting"), None)
        .await
        .unwrap();

    assert_eq!(cache.get(b"hello").await.unwrap(), None);
    let receipt = cache.put(b"hello", b"world".to_vec()).await.unwrap();
    assert_eq!(receipt.commit, Commit::Cache);
    assert_eq!(
        cache.get(b"hello").await.unwrap(),
        Some(Bytes::from_static(b"world"))
    );
    assert_eq!(cache.status().phase, CachePhase::Ready);

    // A change comes after the one before it, in the same history.
    let later = cache.put(b"hello", b"again".to_vec()).await.unwrap();
    assert!(receipt.cursor.is_before(&later.cursor));
    assert_eq!(later.cursor.history, receipt.cursor.history);

    cache.delete(b"hello").await.unwrap();
    assert_eq!(cache.get(b"hello").await.unwrap(), None);
}

#[tokio::test]
async fn datasets_do_not_see_each_others_keys() {
    let runtime = CacheRuntime::new();
    let prices = runtime
        .attach(local("example", "prices"), None)
        .await
        .unwrap();
    let words = runtime
        .attach(local("example", "words"), None)
        .await
        .unwrap();

    prices.put(b"apple", b"3".to_vec()).await.unwrap();

    assert_eq!(words.get(b"apple").await.unwrap(), None);
    // The same key in another namespace is another key.
    let other = runtime
        .attach(local("other", "prices"), None)
        .await
        .unwrap();
    assert_eq!(other.get(b"apple").await.unwrap(), None);
    assert_eq!(runtime.len(), 3);
}

#[tokio::test]
async fn handles_of_one_dataset_share_one_view() {
    let runtime = CacheRuntime::new();
    let spec = local("example", "prices");
    let first = runtime.attach(spec.clone(), None).await.unwrap();
    let second = runtime.attach(spec.clone(), None).await.unwrap();

    first.put(b"k", b"v".to_vec()).await.unwrap();
    assert_eq!(second.get(b"k").await.unwrap().as_deref(), Some(&b"v"[..]));

    // The same dataset under another specification is refused.
    let other = DatasetSpec {
        capacity: CAPACITY / 2,
        ..spec
    };
    assert_eq!(
        runtime.attach(other, None).await.err(),
        Some(AttachError::AlreadyAttached(
            DatasetId::new("example", "prices").unwrap()
        ))
    );
}

#[tokio::test]
async fn a_read_of_several_keys_sees_one_revision() {
    let runtime = CacheRuntime::new();
    let cache = runtime
        .attach(local("example", "pairs"), None)
        .await
        .unwrap();
    cache
        .write([
            Change::put(b"a", Bytes::from_static(b"0")),
            Change::put(b"b", Bytes::from_static(b"0")),
        ])
        .await
        .unwrap();

    // While another task keeps changing both keys together, every read of the two
    // sees one state: never the `a` of one step with the `b` of another.
    let writer = {
        let cache = cache.clone();
        tokio::spawn(async move {
            for step in 1..=4000u32 {
                let text = Bytes::from(format!("{step}"));
                cache
                    .write([
                        Change::put(b"a", text.clone()),
                        Change::put(b"b", text.clone()),
                    ])
                    .await
                    .unwrap();
                // Let the reader run between the steps.
                tokio::task::yield_now().await;
            }
        })
    };
    let mut reads = 0;
    while !writer.is_finished() {
        let read = cache.get_many(&[b"a", b"b"]).await.unwrap();
        assert_eq!(read.values.len(), 2);
        assert_eq!(read.values[0], read.values[1], "one revision for both");
        assert!(read.cursor.is_some());
        reads += 1;
        tokio::task::yield_now().await;
    }
    writer.await.unwrap();
    assert!(reads > 0);
    let last = cache.get_many(&[b"a", b"b"]).await.unwrap();
    assert_eq!(last.values[0].as_deref(), Some(&b"4000"[..]));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dataset_attached_by_many_callers_at_once_is_opened_once() {
    let runtime = Arc::new(CacheRuntime::new());
    let spec = local("example", "prices");
    let mut callers = Vec::new();
    for _ in 0..8 {
        let runtime = Arc::clone(&runtime);
        let spec = spec.clone();
        callers.push(tokio::spawn(async move {
            runtime
                .attach(
                    spec,
                    Some(rgproc::cache::Source::Memory(Arc::new(
                        rgproc::cache::MemorySource::new(),
                    ))),
                )
                .await
                .unwrap()
        }));
    }
    let mut views = Vec::new();
    for caller in callers {
        views.push(caller.await.unwrap());
    }
    // One view, which every caller shares: what one puts, the others read.
    views[0].put(b"k", b"v".to_vec()).await.unwrap();
    for view in &views[1..] {
        assert_eq!(view.get(b"k").await.unwrap().as_deref(), Some(&b"v"[..]));
    }
    assert_eq!(runtime.len(), 1);
}

#[tokio::test]
async fn a_dataset_with_no_shard_is_refused() {
    // A count that comes from a configuration is not checked where it is read: the
    // dataset is.
    let none: ShardCount = serde_json::from_str("0").unwrap();
    let runtime = CacheRuntime::new();
    let refused = runtime
        .attach(
            DatasetSpec::sharded(
                DatasetId::new("example", "prices").unwrap(),
                Encoding::parse("text").unwrap(),
                CAPACITY,
                none,
                rgproc::cache::Allowed::default(),
            ),
            None,
        )
        .await;
    assert!(
        matches!(refused, Err(AttachError::Invalid(_))),
        "{refused:?}"
    );
}
