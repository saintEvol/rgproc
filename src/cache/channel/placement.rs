use crate::cache::ShardCount;
use crate::cache::ShardId;
use crate::cache::channel::expected::Expected;

/// What a host of a dataset serves.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Placement {
    /// The whole dataset: its changes, and all there is to load a full view of it.
    Dataset,
    /// Some shards of a sharded dataset, out of how many.
    Shards {
        count: ShardCount,
        owned: Vec<ShardId>,
    },
}

impl Placement {
    /// Whether the host serves the shard.
    pub(crate) fn covers(&self, shard: ShardId) -> bool {
        match self {
            Self::Dataset => true,
            Self::Shards { owned, .. } => owned.contains(&shard),
        }
    }

    /// Whether the host serves what a caller needs of it.
    pub(crate) fn serves(&self, expected: &Expected) -> bool {
        match (self, expected) {
            (Self::Dataset, Expected::Dataset) => true,
            (
                Self::Shards { count, owned },
                Expected::Shard {
                    count: wanted,
                    shard,
                },
            ) => count == wanted && owned.contains(shard),
            _ => false,
        }
    }
}
