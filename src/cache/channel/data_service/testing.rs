//! A host for the tests of the data service, serving whatever source a test gives.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::sync::Arc;

use crate::cache::Allowed;
use crate::cache::DatasetId;
use crate::cache::DatasetSource;
use crate::cache::channel::data_service::data_service::DataService;
use crate::cache::channel::holder::Holder;
use crate::cache::channel::placement::Placement;
use crate::id::BootId;
use crate::id::ClusterId;
use crate::id::EndpointId;
use crate::id::Principal;
use crate::id::Target;
use crate::registration::Ownership;
use crate::resource::GrantFence;
use crate::resource::ResourceName;

/// A host of the whole dataset, serving `source`: the service, the dataset, a caller
/// that may read it, and the holder that caller resolved.
pub(super) fn served(
    source: Arc<dyn DatasetSource>,
) -> (DataService, DatasetId, Principal, Holder) {
    let dataset = DatasetId::new("example", "prices").unwrap();
    let reader = Principal::parse("reader").unwrap();
    let target = Target::new(BootId::mint(), EndpointId::mint());
    let fence = GrantFence::new(
        ClusterId::mint(),
        ResourceName::parse("example.prices.source").unwrap(),
        3,
    );
    let service = DataService::new(
        dataset.clone(),
        Placement::Dataset,
        source,
        target,
        vec![fence.clone()],
        Ownership::open_for_an_hour(),
        Allowed {
            readers: BTreeSet::from([reader.clone()]),
            writers: BTreeSet::new(),
        },
        BTreeMap::new(),
        std::sync::Weak::new(),
        Arc::default(),
    );
    (service, dataset, reader, Holder { target, fence })
}
