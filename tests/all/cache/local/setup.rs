//! How a test attaches a dataset that lives in this process alone.

use rgproc::cache::DatasetId;
use rgproc::cache::DatasetSpec;
use rgproc::cache::Encoding;

pub(super) const CAPACITY: usize = 1 << 20;

pub(super) fn local(namespace: &str, name: &str) -> DatasetSpec {
    DatasetSpec::local(
        DatasetId::new(namespace, name).unwrap(),
        Encoding::parse("text").unwrap(),
        CAPACITY,
    )
}
