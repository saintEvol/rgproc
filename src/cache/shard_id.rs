use std::fmt;

/// One logical shard of a dataset. Its number is below the shard count.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, serde::Serialize, serde::Deserialize,
)]
pub struct ShardId(u32);

impl ShardId {
    pub const fn new(number: u32) -> Self {
        Self(number)
    }

    pub const fn get(&self) -> u32 {
        self.0
    }
}

impl fmt::Display for ShardId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}
