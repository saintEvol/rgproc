//! The commands a test gives the example process, as the JSON lines it reads.

use serde_json::Value;
use serde_json::json;

/// How long a command that waits for the dataset gives it.
const WAIT_MS: u64 = 30_000;

/// How long a command that waits for a whole dataset to load gives it.
const LOAD_MS: u64 = 120_000;

/// The next id of a command, which its answer names.
pub(crate) fn numbered() -> u64 {
    use std::sync::atomic::AtomicU64;
    use std::sync::atomic::Ordering;
    static NEXT: AtomicU64 = AtomicU64::new(1);
    NEXT.fetch_add(1, Ordering::Relaxed)
}

/// Read a key.
pub(crate) fn get(key: &str) -> Value {
    json!({"id": numbered(), "do": "get", "key": key})
}

/// Set a key.
pub(crate) fn put(key: &str, value: &str) -> Value {
    json!({"id": numbered(), "do": "put", "key": key, "value": value})
}

/// Remove a key.
pub(crate) fn delete(key: &str) -> Value {
    json!({"id": numbered(), "do": "delete", "key": key})
}

/// Ask where the view is, and what the process sent and received.
pub(crate) fn status() -> Value {
    json!({"id": numbered(), "do": "status"})
}

/// Ask for every key and value of the view of a process.
pub(crate) fn dump() -> Value {
    json!({"id": numbered(), "do": "dump"})
}

/// Wait until the view applied a cursor.
pub(crate) fn wait_applied(cursor: &str) -> Value {
    json!({"id": numbered(), "do": "wait_applied", "cursor": cursor, "timeout_ms": WAIT_MS})
}

/// Wait until the view is ready to be read.
pub(crate) fn wait_ready() -> Value {
    json!({"id": numbered(), "do": "wait_ready", "timeout_ms": LOAD_MS})
}

/// Time many reads of one key.
pub(crate) fn measure_reads(key: &str, count: u64) -> Value {
    json!({"id": numbered(), "do": "measure_reads", "key": key, "count": count})
}

/// Put `count` keys, each with a value of `value_size` bytes.
pub(crate) fn load(count: u64, value_size: usize) -> Value {
    json!({"id": numbered(), "do": "load", "count": count, "value_size": value_size})
}
