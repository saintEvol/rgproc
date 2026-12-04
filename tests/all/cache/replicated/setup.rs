//! How a test sets a replicated dataset up, and checks that every process is at one
//! revision.

use std::time::Duration;
use std::time::Instant;

use rgproc::cache::Allowed;
use rgproc::cache::CachePhase;
use rgproc::cache::DataCursor;
use rgproc::cache::DatasetCache;
use rgproc::cache::DatasetId;
use rgproc::cache::DatasetSpec;
use rgproc::cache::Encoding;
use rgproc::cache::Source;
use rgproc::id::Principal;

use crate::support::CacheProcess;
use crate::support::Who;

/// How much a process keeps for a dataset.
pub(super) const CAPACITY: usize = 1 << 20;

/// How long a view gets to become ready, or to take a change.
pub(super) const SOON: Duration = Duration::from_secs(10);

/// Everyone may read and change the datasets of these tests.
pub(super) fn allowed() -> Allowed {
    let principal = |who: &Who| Principal::parse(who.name()).expect("the names are valid");
    Allowed {
        readers: Who::all().iter().map(principal).collect(),
        writers: Who::all().iter().map(principal).collect(),
    }
}

/// A dataset every process may fill up to `capacity` bytes with.
pub(super) fn spec(dataset: &DatasetId, capacity: usize) -> DatasetSpec {
    DatasetSpec::replicated(
        dataset.clone(),
        Encoding::parse("text").unwrap(),
        capacity,
        allowed(),
    )
}

/// A deadline that gives a view time to get there.
pub(super) fn soon() -> Instant {
    Instant::now() + SOON
}

/// The process hosts the dataset, committing through `source`.
pub(super) async fn hosting(
    process: &CacheProcess,
    spec: DatasetSpec,
    source: Source,
) -> DatasetCache {
    let cache = process
        .runtime
        .attach(spec, Some(source))
        .await
        .expect("the source of the dataset is hosted");
    cache
        .wait_ready(soon())
        .await
        .expect("the host has its view");
    cache
}

/// The process hosts nothing, and holds a full view of the dataset.
pub(super) async fn replica(process: &CacheProcess, spec: DatasetSpec) -> DatasetCache {
    let cache = process
        .runtime
        .attach(spec, None)
        .await
        .expect("a process that hosts nothing attaches");
    cache
        .wait_ready(soon())
        .await
        .expect("the view of the process becomes ready");
    cache
}

/// Wait until every view applied `cursor`.
pub(super) async fn applied_everywhere(views: &[&DatasetCache], cursor: DataCursor) {
    for view in views {
        view.wait_applied(cursor, soon())
            .await
            .expect("the view takes the change");
    }
}

/// Assert that the views are at one cursor and hold the same keys and values.
pub(super) fn one_revision(views: &[&DatasetCache]) {
    let first = views[0].status();
    for view in views {
        let status = view.status();
        assert_eq!(status.applied, first.applied, "every view is at one cursor");
        assert_eq!(
            view.entries().unwrap(),
            views[0].entries().unwrap(),
            "every view holds the same keys"
        );
        assert_eq!(status.phase, CachePhase::Ready);
    }
}

/// The key number `at` of a dataset.
pub(super) fn key(at: usize) -> Vec<u8> {
    format!("key-{at:03}").into_bytes()
}

pub(super) fn value(at: usize) -> Vec<u8> {
    format!("value-{at}").into_bytes()
}
