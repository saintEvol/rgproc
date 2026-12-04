use crate::cache::ShardCount;
use crate::cache::ShardId;

/// What a caller needs the endpoint it resolves to serve.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Expected {
    /// The whole dataset.
    Dataset,
    /// One shard of a dataset that has so many shards.
    Shard { count: ShardCount, shard: ShardId },
}
