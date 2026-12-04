use super::carried::carried;
use super::testing::served;
use crate::cache::Allowed;
use crate::cache::Change;
use crate::cache::ChangeBatch;
use crate::cache::ChangeRequest;
use crate::cache::DataCursor;
use crate::cache::DatasetId;
use crate::cache::DatasetSource;
use crate::cache::DatasetSpec;
use crate::cache::Encoding;
use crate::cache::HistoryId;
use crate::cache::MemorySource;
use crate::cache::Operation;
use crate::cache::PAGE_ENTRIES;
use crate::cache::ShardCount;
use crate::cache::ShardId;
use crate::cache::channel::DataRequest;
use crate::cache::channel::data_reply::DataReply;
use crate::cache::channel::data_request::MAX_KEYS;
use crate::cache::channel::data_service::data_service::DataService;
use crate::cache::channel::holder::Holder;
use crate::cache::channel::placement::Placement;
use crate::cache::channel::refusal::Refusal;
use crate::cache::channel::snapshot_id::SnapshotId;
use crate::cache::dataset::Dataset;
use crate::cache::fill::Fill;
use crate::cache::host::Host;
use crate::cache::letting::Letting;
use crate::cache::purpose::MAX_CHANGE_BYTES;
use crate::cache::shard_layout::ShardLayout;
use crate::id::BootId;
use crate::id::ClusterId;
use crate::id::EndpointId;
use crate::id::Principal;
use crate::id::Target;
use crate::registration::Ownership;
use crate::resource::GrantFence;
use crate::resource::ResourceName;
use bytes::Bytes;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::sync::Arc;

/// How many shards the dataset of the tests has. The host owns the first.
const COUNT: ShardCount = ShardCount::new(4);

/// A host of shard 0 of a dataset, holding the name under `ownership`: its
/// service, the dataset, its activation and its grant.
fn host(
    ownership: Ownership,
) -> (
    DataService,
    Arc<MemorySource>,
    DatasetId,
    Target,
    GrantFence,
) {
    let dataset = DatasetId::new("example", "prices").unwrap();
    let target = Target::new(BootId::mint(), EndpointId::mint());
    let fence = GrantFence::new(
        ClusterId::mint(),
        ResourceName::parse("example.prices.shard.0").unwrap(),
        3,
    );
    // `reader` may read the dataset, and `writer` may read and change it.
    let reader = Principal::parse("reader").unwrap();
    let writer = Principal::parse("writer").unwrap();
    let memory = Arc::new(MemorySource::new());
    let source: Arc<dyn DatasetSource> = memory.clone();
    let service = DataService::new(
        dataset.clone(),
        Placement::Shards {
            count: COUNT,
            owned: vec![ShardId::new(0)],
        },
        Arc::clone(&source),
        target,
        vec![fence.clone()],
        ownership,
        Allowed {
            readers: BTreeSet::from([reader, writer.clone()]),
            writers: BTreeSet::from([writer]),
        },
        BTreeMap::new(),
        std::sync::Weak::new(),
        Arc::default(),
    );
    (service, memory, dataset, target, fence)
}

/// A key that lands in `shard`.
fn key_in(shard: u32) -> Vec<u8> {
    let layout = ShardLayout::new(COUNT);
    (0..)
        .map(|at| format!("key-{at}").into_bytes())
        .find(|key| layout.shard_of(key).get() == shard)
        .expect("some key lands in every shard")
}

/// A read of one key of `shard`, by the holder described.
fn read(shard: u32, dataset: &DatasetId, target: Target, fence: GrantFence) -> DataRequest {
    DataRequest::Read {
        dataset: dataset.clone(),
        keys: vec![key_in(shard)],
        holder: Holder { target, fence },
    }
}

#[test]
fn a_request_is_served_to_the_holder_it_resolved_and_to_who_may() {
    let (service, _, dataset, target, fence) = host(Ownership::open_for_an_hour());
    let reader = Principal::parse("reader").unwrap();
    let outsider = Principal::parse("outsider").unwrap();
    let another_target = Target::new(BootId::mint(), EndpointId::mint());
    let another_grant = GrantFence::new(fence.cluster, fence.name.clone(), 4);
    let asked = || read(0, &dataset, target, fence.clone());

    // The holder the caller resolved, and a caller who may read.
    assert_eq!(service.admit(Some(&reader), &asked()), None);
    // A caller with no principal behind its certificate, or one that may not.
    assert_eq!(service.admit(None, &asked()), Some(Refusal::NotPermitted));
    assert_eq!(
        service.admit(Some(&outsider), &asked()),
        Some(Refusal::NotPermitted)
    );
    // The activation was replaced: the caller has to resolve the name again.
    assert_eq!(
        service.admit(
            Some(&reader),
            &read(0, &dataset, another_target, fence.clone())
        ),
        Some(Refusal::StaleTarget)
    );
    // The name is held under another grant than the one the caller resolved.
    assert_eq!(
        service.admit(Some(&reader), &read(0, &dataset, target, another_grant)),
        Some(Refusal::StaleFence)
    );
    // The request is about another dataset.
    let other = DatasetId::new("example", "other").unwrap();
    assert_eq!(
        service.admit(Some(&reader), &read(0, &other, target, fence.clone())),
        Some(Refusal::OtherDataset(other))
    );
    // The host does not own the shard the key is in.
    assert_eq!(
        service.admit(Some(&reader), &read(1, &dataset, target, fence.clone())),
        Some(Refusal::NotOwned(ShardId::new(1)))
    );
    // A caller who may only read may not change the dataset.
    let write = DataRequest::Write {
        dataset: dataset.clone(),
        request: ChangeRequest::one(Change::put(key_in(0), Bytes::new())),
        holder: Holder {
            target,
            fence: fence.clone(),
        },
    };
    assert_eq!(
        service.admit(Some(&reader), &write),
        Some(Refusal::NotPermitted)
    );
    // Whoever may change the dataset may send that request.
    let writer = Principal::parse("writer").unwrap();
    assert_eq!(service.admit(Some(&writer), &write), None);
}

#[tokio::test]
async fn a_snapshot_the_caller_let_go_is_not_held_for_it() {
    let (service, memory, dataset, target, fence) = host(Ownership::open_for_an_hour());
    // More than one page of keys.
    for at in 0..(2 * PAGE_ENTRIES as u32) {
        memory
            .submit(&ChangeRequest::one(Change::put(
                format!("k{at:06}"),
                Bytes::new(),
            )))
            .unwrap();
    }
    let reader = Principal::parse("reader").unwrap();
    let holder = Holder {
        target,
        fence: fence.clone(),
    };
    let snapshot = SnapshotId::mint();
    let first = service
        .handle(
            Some(reader.clone()),
            DataRequest::Snapshot {
                dataset: dataset.clone(),
                snapshot,
                after: None,
                holder: holder.clone(),
            },
        )
        .await;
    assert!(
        matches!(first, DataReply::Page { more: true, .. }),
        "the first page leaves more to read: {first:?}"
    );

    // The caller lets go of the snapshot before the last page. The host holds it for
    // the caller no more.
    let released = service
        .handle(
            Some(reader.clone()),
            DataRequest::Release {
                dataset: dataset.clone(),
                snapshot,
                holder: holder.clone(),
            },
        )
        .await;
    assert_eq!(released, DataReply::Released);
    let next = service
        .handle(
            Some(reader),
            DataRequest::Snapshot {
                dataset,
                snapshot,
                after: Some(b"k001023".to_vec()),
                holder,
            },
        )
        .await;
    assert_eq!(next, DataReply::Refused(Refusal::SnapshotGone));
}

#[test]
fn an_answer_of_changes_carries_whole_batches_up_to_about_its_bound() {
    let before = DataCursor::new(HistoryId::mint(), 0);
    let after = DataCursor::new(HistoryId::mint(), 1);
    let batch = |bytes: usize| ChangeBatch {
        before,
        after,
        changes: vec![Operation::Put {
            key: vec![b'k'; bytes],
            value: Bytes::new(),
        }],
    };
    // A batch takes more on the channel than its key and its value, and never less
    // than is said of it.
    let six = batch(6);
    assert!(six.wire_bytes() > 6);
    // Whole batches while they fit, and none of those beyond.
    let answer = carried(
        vec![batch(6), batch(6), batch(6), batch(1)],
        six.wire_bytes() * 2,
    );
    assert_eq!(answer.len(), 2);
    // One batch at least, however large.
    let answer = carried(vec![batch(100), batch(1)], 13);
    assert_eq!(answer.len(), 1);
    // All of them when they fit.
    let bound = six.wire_bytes() * 2 + batch(1).wire_bytes();
    let answer = carried(vec![batch(6), batch(6), batch(1)], bound);
    assert_eq!(answer.len(), 3);

    // Batches of many small changes take far more on the channel than their keys do:
    // an answer of them is cut to what the channel carries, and does not grow past it
    // because only the keys were counted.
    let many = ChangeBatch {
        before,
        after,
        changes: vec![Operation::Delete { key: Vec::new() }; MAX_KEYS],
    };
    // Eight batches of two and a half megabytes each on the channel: six go into
    // sixteen megabytes, and seven do not.
    let answer = carried(vec![many; 8], 16 << 20);
    assert_eq!(answer.len(), 6, "as many whole batches as fit are carried");
    let encoded = rmp_serde::to_vec_named(&DataReply::Batches(answer))
        .unwrap()
        .len();
    assert!(encoded <= 16 << 20, "{encoded} bytes are encoded");
}

#[tokio::test]
async fn a_snapshot_the_host_lets_go_is_released_to_the_source() {
    let letting = Arc::new(Letting {
        bytes: 4,
        ..Letting::default()
    });
    let source: Arc<dyn DatasetSource> = letting.clone();
    let (service, dataset, reader, holder) = served(source);
    let snapshot = SnapshotId::mint();
    let snapshot_of = |snapshot, after| DataRequest::Snapshot {
        dataset: dataset.clone(),
        snapshot,
        after,
        holder: holder.clone(),
    };
    let first = service
        .handle(Some(reader.clone()), snapshot_of(snapshot, None))
        .await;
    assert!(
        matches!(first, DataReply::Page { more: true, .. }),
        "{first:?}"
    );
    assert_eq!(letting.released(), 0, "a snapshot its caller reads is held");

    // The caller lets go of it before the last page: the source is told.
    let released = service
        .handle(
            Some(reader.clone()),
            DataRequest::Release {
                dataset: dataset.clone(),
                snapshot,
                holder: holder.clone(),
            },
        )
        .await;
    assert_eq!(released, DataReply::Released);
    assert_eq!(letting.released(), 1);

    // Another is read to its last page: the source is told then too.
    let last = SnapshotId::mint();
    let first = service
        .handle(Some(reader.clone()), snapshot_of(last, None))
        .await;
    assert!(matches!(first, DataReply::Page { more: true, .. }));
    let second = service
        .handle(Some(reader.clone()), snapshot_of(last, Some(b"k".to_vec())))
        .await;
    assert!(
        matches!(second, DataReply::Page { more: false, .. }),
        "{second:?}"
    );
    assert_eq!(letting.released(), 2);
}

#[test]
fn a_request_about_too_many_keys_is_not_taken_apart() {
    let (service, _, dataset, target, fence) = host(Ownership::open_for_an_hour());
    let reader = Principal::parse("reader").unwrap();
    let keys = vec![key_in(0); crate::cache::channel::data_request::MAX_KEYS + 1];
    assert_eq!(
        service.admit(
            Some(&reader),
            &DataRequest::Read {
                dataset,
                keys,
                holder: Holder { target, fence },
            }
        ),
        Some(Refusal::TooManyKeys)
    );
}

#[test]
fn a_host_that_lost_its_name_serves_nothing() {
    let (service, _, dataset, target, fence) = host(Ownership::lost_already());
    let reader = Principal::parse("reader").unwrap();
    assert_eq!(
        service.admit(Some(&reader), &read(0, &dataset, target, fence)),
        Some(Refusal::NotHeld)
    );
    // That is known before anything of a request is read: no body is read for it.
    assert_eq!(
        service.welcomes(Some(&reader), crate::cache::purpose::Purpose::Read),
        Some(Refusal::NotHeld)
    );
}

#[tokio::test]
async fn an_answer_of_values_larger_than_the_channel_carries_is_not_made() {
    let dataset_id = DatasetId::new("example", "prices").unwrap();
    let reader = Principal::parse("reader").unwrap();
    // A view with room for two values of nearly half an answer each. Whoever may
    // read the dataset may read it through the service too.
    let allowed = Allowed {
        readers: BTreeSet::from([reader.clone()]),
        writers: BTreeSet::new(),
    };
    let spec = DatasetSpec::replicated(
        dataset_id.clone(),
        Encoding::parse("text").unwrap(),
        64 << 20,
        allowed.clone(),
    );
    let memory = Arc::new(MemorySource::new());
    let source: Arc<dyn DatasetSource> = memory.clone();
    let half = MAX_CHANGE_BYTES / 2 + 1;
    // Two changes, in two requests: one request of both would be more than the
    // channel carries.
    memory
        .submit(&ChangeRequest::one(Change::put(
            b"large-1",
            vec![b'v'; half],
        )))
        .unwrap();
    memory
        .submit(&ChangeRequest::one(Change::put(
            b"large-2",
            vec![b'w'; half],
        )))
        .unwrap();
    let view = Arc::new(Dataset::hosted(
        spec,
        Arc::new(Host {
            source,
            fill: Fill::None,
            ownership: None,
        }),
    ));
    view.load().await.unwrap();
    let target = Target::new(BootId::mint(), EndpointId::mint());
    let fence = GrantFence::new(
        ClusterId::mint(),
        ResourceName::parse("example.prices.source").unwrap(),
        3,
    );
    let service = DataService::new(
        dataset_id.clone(),
        Placement::Dataset,
        memory,
        target,
        vec![fence.clone()],
        Ownership::open_for_an_hour(),
        allowed,
        BTreeMap::new(),
        Arc::downgrade(&view),
        Arc::default(),
    );
    let read = |keys: &[&[u8]]| DataRequest::Read {
        dataset: dataset_id.clone(),
        keys: keys.iter().map(|key| key.to_vec()).collect(),
        holder: Holder {
            target,
            fence: fence.clone(),
        },
    };

    // Each value fits in an answer, and is answered.
    let one = service
        .handle(Some(reader.clone()), read(&[b"large-1"]))
        .await;
    assert!(matches!(one, DataReply::Values(values) if values.len() == 1));
    // The two together do not: the host does not make an answer that could not be
    // taken.
    let both = service
        .handle(Some(reader), read(&[b"large-1", b"large-2"]))
        .await;
    assert_eq!(both, DataReply::Refused(Refusal::TooLarge));
}
