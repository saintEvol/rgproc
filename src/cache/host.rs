use std::sync::Arc;

use crate::cache::DatasetSource;
use crate::cache::fill::Fill;
use crate::registration::Ownership;

/// The side of a dataset that commits its changes, in a process that hosts part of it.
pub(crate) struct Host {
    /// What commits every change, and what the view is loaded from.
    pub(crate) source: Arc<dyn DatasetSource>,
    /// What fills a key the view does not hold.
    pub(crate) fill: Fill,
    /// The gate of the session that holds the name the dataset is hosted under, when
    /// it is hosted under one. Once the name is lost, the host commits nothing more.
    pub(crate) ownership: Option<Ownership>,
}
