use std::fmt;

/// The number of logical shards a dataset is split into. It is positive.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, serde::Serialize, serde::Deserialize,
)]
pub struct ShardCount(u32);

/// The number of shards a dataset has when nothing else is said.
pub const DEFAULT_SHARDS: ShardCount = ShardCount::new(8);

impl ShardCount {
    /// The count `shards`, which has to be positive: a dataset with no shard has nowhere to put a key.
    pub const fn new(shards: u32) -> Self {
        assert!(shards > 0, "a dataset has at least one shard");
        Self(shards)
    }

    pub const fn get(&self) -> u32 {
        self.0
    }
}

impl fmt::Display for ShardCount {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}
