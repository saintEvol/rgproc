use std::sync::Arc;
use std::time::Duration;
use std::time::Instant;

use bytes::Bytes;
use rgproc::cache::CacheError;
use rgproc::cache::CachePhase;
use rgproc::cache::Change;
use rgproc::cache::ChangeRequest;
use rgproc::cache::Commit;
use rgproc::cache::DatasetSource;
use rgproc::cache::Interrupt;
use rgproc::cache::ShardId;
use rgproc::cache::Source;

use crate::support::Fault;
use crate::support::MapLoader;
use crate::support::Processes;
use crate::support::Replaying;
use crate::support::SlowKeyStore;
use crate::support::Who;

use super::keys_in;
use super::owning_none;
use super::slow_changes::SlowChanges;
use super::spec;

#[tokio::test]
async fn the_shard_acknowledges_and_replays_writes_while_the_change_feed_is_blocked() {
    let processes = Processes::start().await;
    let dataset = processes.dataset("example", "prices");
    let shard = dataset.shard_name(ShardId::new(0));
    let key = keys_in(0, 1).pop().unwrap();
    let owner = processes.process(Who::Writer, &[shard]).await;
    let specification = spec(&dataset, &Who::all());
    let (source, feed) = SlowChanges::new();
    let source = Arc::new(source);
    let host = owner
        .runtime
        .attach(specification.clone(), Some(Source::Adapter(source.clone())))
        .await
        .unwrap();
    let reader = processes.onlooker(Who::Observer).await;
    let remote = owning_none(&reader, specification).await;
    let before = source.head().await.unwrap();
    let request = ChangeRequest::one(Change::put(key.clone(), b"value".to_vec()));
    feed.send_replace(false);

    let receipt = tokio::time::timeout(Duration::from_secs(2), remote.submit(request.clone()))
        .await
        .expect("the receipt arrives while the feed is still held")
        .unwrap();
    assert_eq!(receipt.commit, Commit::Persistent);
    assert_eq!(receipt.cursor.position, before.position + 1);
    assert_eq!(host.status().applied, Some(before));
    assert_eq!(host.status().phase, CachePhase::CatchingUp);
    let replayed = tokio::time::timeout(Duration::from_secs(2), remote.submit(request))
        .await
        .expect("a replay goes to the source while the feed is still held")
        .unwrap();
    assert_eq!(replayed, receipt);
    assert_eq!(source.head().await.unwrap(), receipt.cursor);

    feed.send_replace(true);
    host.wait_applied(receipt.cursor, Instant::now() + Duration::from_secs(2))
        .await
        .unwrap();
    assert_eq!(
        host.get(&key).await.unwrap().as_deref(),
        Some(&b"value"[..])
    );
}

#[tokio::test]
async fn a_delayed_shard_fill_does_not_resurrect_a_directly_deleted_key() {
    let processes = Processes::start().await;
    let dataset = processes.dataset("example", "prices");
    let shard = dataset.shard_name(ShardId::new(0));
    let key = keys_in(0, 1).pop().unwrap();
    let (source, mut gate) = SlowKeyStore::new();
    source.commit(Change::put(key.clone(), Bytes::from_static(b"old")));
    let source = Arc::new(source);
    let owner = processes.process(Who::Writer, &[shard]).await;
    let cache = owner
        .runtime
        .attach(
            spec(&dataset, &Who::all()),
            Some(Source::Adapter(source.clone())),
        )
        .await
        .unwrap();
    let reading = {
        let cache = cache.clone();
        let key = key.clone();
        tokio::spawn(async move { cache.get(&key).await })
    };
    gate.reads_begun(1).await;
    source.commit(Change::delete(key.clone()));
    let deleted = source.head().await.unwrap();
    gate.open();

    assert_eq!(reading.await.unwrap().unwrap(), None);
    assert_eq!(cache.get(&key).await.unwrap(), None);
    assert_eq!(cache.status().applied, Some(deleted));
}

#[tokio::test]
async fn a_committed_write_keeps_its_receipt_when_view_sync_fails() {
    let processes = Processes::start().await;
    let dataset = processes.dataset("example", "prices");
    let shard = dataset.shard_name(ShardId::new(0));
    let key = keys_in(0, 1).pop().unwrap();
    let source = Arc::new(Replaying::plain());
    let owner = processes.process(Who::Writer, &[shard]).await;
    let specification = spec(&dataset, &Who::all());
    let cache = owner
        .runtime
        .attach(specification.clone(), Some(Source::Adapter(source.clone())))
        .await
        .unwrap();
    let reader = processes.onlooker(Who::Observer).await;
    let remote = owning_none(&reader, specification).await;
    let before = source.head().await.unwrap();
    let request = ChangeRequest::one(Change::put(key.clone(), b"value".to_vec()));
    source.arm(Fault::RefuseOnce);

    let receipt = remote.submit(request.clone()).await.unwrap();
    assert_eq!(receipt.cursor.position, before.position + 1);
    assert_eq!(source.head().await.unwrap(), receipt.cursor);
    assert_eq!(
        cache.status().phase,
        CachePhase::Interrupted(Interrupt::Disconnected)
    );
    assert_eq!(remote.submit(request).await.unwrap(), receipt);
    assert_eq!(source.head().await.unwrap(), receipt.cursor);

    source.arm(Fault::LoseAnswerOnce);
    let error = remote.put(key, b"next".to_vec()).await.unwrap_err();
    let CacheError::Indeterminate { request, .. } = error else {
        panic!("the source did not return a receipt: {error:?}");
    };
    let committed = source.head().await.unwrap();
    assert_eq!(committed.position, receipt.cursor.position + 1);
    assert_eq!(remote.submit(request).await.unwrap().cursor, committed);
    assert_eq!(source.head().await.unwrap(), committed);
}

#[tokio::test]
async fn a_remote_shard_preserves_the_on_demand_miss() {
    let processes = Processes::start().await;
    let dataset = processes.dataset("example", "prices");
    let shard = dataset.shard_name(ShardId::new(0));
    let key = keys_in(0, 1).pop().unwrap();
    let host = processes.process(Who::Writer, &[shard]).await;
    let reader = processes.onlooker(Who::Observer).await;
    let specification = spec(&dataset, &Who::all());
    let owned = host
        .runtime
        .attach(
            specification.clone(),
            Some(Source::OnDemand(Arc::new(MapLoader::new()))),
        )
        .await
        .unwrap();
    let remote = owning_none(&reader, specification).await;
    assert_eq!(owned.get(&key).await, Err(CacheError::Miss));
    assert_eq!(remote.get(&key).await, Err(CacheError::Miss));
}
