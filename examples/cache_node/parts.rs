use rgproc::cache::DatasetId;
use rgproc::id::BootId;
use rgproc::registration::Registration;

/// What the process brings to its dataset.
pub(crate) struct Parts {
    pub(crate) dataset: DatasetId,
    pub(crate) boot: BootId,
    pub(crate) registration: Option<Registration>,
}
