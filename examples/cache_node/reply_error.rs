use serde::Serialize;

use rgproc::cache::CacheError;

/// Why a command was not done.
#[derive(Debug, Serialize)]
pub struct ReplyError {
    /// What kind of failure, such as `miss` or `not_loaded`.
    pub kind: &'static str,
    pub message: String,
}

/// A failure of a command, by kind.
pub fn refused(error: CacheError) -> ReplyError {
    ReplyError {
        kind: kind(&error),
        message: error.to_string(),
    }
}

/// The kind of a failure of the cache, as a word.
fn kind(error: &CacheError) -> &'static str {
    match error {
        CacheError::NotLoaded => "not_loaded",
        CacheError::Interrupted(_) => "interrupted",
        CacheError::NotPermitted => "not_permitted",
        CacheError::Miss => "miss",
        CacheError::Capacity => "capacity",
        CacheError::TooLarge => "too_large",
        CacheError::AcrossShards => "across_shards",
        CacheError::Conflict { .. } => "conflict",
        CacheError::Timeout { .. } => "timeout",
        CacheError::Unavailable(_) => "unavailable",
        CacheError::Indeterminate { .. } => "indeterminate",
    }
}
