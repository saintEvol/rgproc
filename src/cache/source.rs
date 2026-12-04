use std::sync::Arc;

use crate::cache::DatasetSource;
use crate::cache::KeyLoader;
use crate::cache::MemorySource;

/// Where the data of a dataset is committed, for a process that hosts part of it.
///
/// What a process needs depends on what it holds: a name of the dataset to host with,
/// and a source when it holds one. A process that holds nothing of the dataset passes
/// `None`, and reads the dataset where another process hosts it.
#[derive(Clone)]
pub enum Source {
    /// The dataset is held in the memory of this process. A change lasts as long as
    /// that memory does.
    Memory(Arc<MemorySource>),
    /// A cache that fills itself on demand through the loader. The changes made in
    /// this process stay in this process.
    OnDemand(Arc<dyn KeyLoader>),
    /// The storage the application owns. It commits every change, reads keys back,
    /// and can be followed while it changes.
    Adapter(Arc<dyn DatasetSource>),
}
