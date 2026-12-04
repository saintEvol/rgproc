use rgproc::cache::CacheMode;
use rgproc::cache::DatasetId;
use rgproc::cache::ShardId;
use rgproc::id::BootId;
use rgproc::id::SessionId;

use super::answer::now_micros;

/// What a process says about itself once it takes part in its dataset.
#[derive(Debug, serde::Serialize)]
pub struct Serving {
    pub pid: u32,
    pub boot: BootId,
    /// The session of the process, when it holds names.
    pub session: Option<SessionId>,
    pub mode: CacheMode,
    pub dataset: DatasetId,
    /// The shards the process owns, when the dataset is sharded.
    pub owned_shards: Vec<ShardId>,
    /// How long attaching the dataset took inside the process.
    pub attach_micros: u64,
    pub at_micros: u64,
}

impl Serving {
    pub fn now(
        pid: u32,
        boot: BootId,
        session: Option<SessionId>,
        mode: CacheMode,
        dataset: DatasetId,
        owned_shards: Vec<ShardId>,
        attach_micros: u64,
    ) -> Self {
        Self {
            pid,
            boot,
            session,
            mode,
            dataset,
            owned_shards,
            attach_micros,
            at_micros: now_micros(),
        }
    }
}
