use sha2::Digest;
use sha2::Sha256;

use crate::cache::ShardCount;
use crate::cache::ShardId;

/// How the keys of a sharded dataset are placed on its shards.
///
/// The rule is fixed, so every process that knows the shard count of a dataset finds
/// the same shard for a key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ShardLayout {
    count: ShardCount,
}

impl ShardLayout {
    ///
    /// The count is positive, as a dataset with no shard has nowhere to put a key.
    pub const fn new(count: ShardCount) -> Self {
        assert!(count.get() > 0, "a dataset has at least one shard");
        Self { count }
    }

    pub const fn count(&self) -> ShardCount {
        self.count
    }

    /// The shard of `key`: the first eight bytes of the SHA-256 of the key, read as a
    /// big-endian number, modulo the shard count.
    pub fn shard_of(&self, key: &[u8]) -> ShardId {
        let digest = Sha256::digest(key);
        let first: [u8; 8] = digest[..8].try_into().expect("SHA-256 yields 32 bytes");
        ShardId::new((u64::from_be_bytes(first) % u64::from(self.count.get())) as u32)
    }
}
