use std::time::Instant;

use rgproc::cache::CacheError;
use rgproc::cache::Change;
use rgproc::cache::DataCursor;
use rgproc::cache::DatasetCache;

/// How a bulk load went.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct Loaded {
    /// How many keys were put.
    pub keys: u64,
    /// The bytes of every value put.
    pub value_bytes: u64,
    /// How long the load took, in microseconds.
    pub micros: u64,
    /// The cursor the dataset is at now.
    pub cursor: DataCursor,
}

/// The name of the key number `at` of a bulk load.
pub fn key_of(prefix: &str, at: u64) -> Vec<u8> {
    format!("{prefix}{at:07}").into_bytes()
}

/// Put `count` keys with values of `value_size` bytes, as transactions of many keys.
pub async fn load(
    cache: &DatasetCache,
    prefix: &str,
    count: u64,
    value_size: usize,
) -> Result<Loaded, CacheError> {
    let begun = Instant::now();
    let mut cursor = None;
    for (done, first) in (0..count).step_by(64).enumerate() {
        let changes = (first..(first + 64).min(count))
            .map(|at| Change::put(key_of(prefix, at), vec![b'v'; value_size]));
        cursor = Some(cache.write(changes).await?.cursor);
        // A write that is done at once does not let the runtime run. What goes on in
        // the process, such as renewing the lease of its session, gets to every few
        // transactions.
        if done % 16 == 15 {
            tokio::task::yield_now().await;
        }
    }
    Ok(Loaded {
        keys: count,
        value_bytes: count * value_size as u64,
        micros: begun.elapsed().as_micros() as u64,
        cursor: cursor.ok_or(CacheError::Unavailable(
            "a load puts at least one key".to_owned(),
        ))?,
    })
}
