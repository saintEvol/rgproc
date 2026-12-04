use rgproc::cache::CacheMode;
use rgproc::cache::DatasetCache;
use rgproc::cache::ShardId;
use rgproc::id::BootId;
use rgproc::registration::Registration;

/// The process once it takes part in its dataset.
pub struct Process {
    pub cache: DatasetCache,
    /// The session that holds the names the process hosts the dataset under.
    pub registration: Option<Registration>,
    /// The process start, which every activation it publishes belongs to.
    pub boot: BootId,
    pub mode: CacheMode,
    /// The shards of a sharded dataset that this process owns.
    pub owned: Vec<ShardId>,
}
