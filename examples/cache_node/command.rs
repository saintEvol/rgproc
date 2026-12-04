use rgproc::cache::DataCursor;
use rgproc::cache::InvalidCursor;
use serde::Deserialize;

/// What a process is asked to do. One JSON line, answered by one.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "snake_case", tag = "do", deny_unknown_fields)]
pub enum Command {
    /// Set a key.
    Put { id: u64, key: String, value: String },
    /// Remove a key.
    Delete { id: u64, key: String },
    /// Read a key.
    Get { id: u64, key: String },
    /// Read several keys of one revision.
    GetMany { id: u64, keys: Vec<String> },
    /// Every key and value of the view, with its cursor.
    Dump { id: u64 },
    /// Where the view is, and what was sent and received.
    Status { id: u64 },
    /// Wait until the view is ready.
    WaitReady { id: u64, timeout_ms: u64 },
    /// Wait until the view applied a cursor, as `history/position`.
    WaitApplied {
        id: u64,
        cursor: String,
        timeout_ms: u64,
    },
    /// Put many keys at once, for a load.
    Load {
        id: u64,
        count: u64,
        value_size: usize,
        #[serde(default)]
        prefix: String,
    },
    /// Time many reads of one key, and say what they sent.
    MeasureReads { id: u64, key: String, count: u64 },
}

/// Read the cursor of a `wait_applied`, as `history/position`.
pub fn cursor(text: &str) -> Result<DataCursor, InvalidCursor> {
    text.parse()
}
