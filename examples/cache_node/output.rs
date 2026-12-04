//! What the process says to the process that drives it: one JSON line per answer.

use std::io::Write;

/// Print one JSON line, and flush it: another process reads the answer.
pub fn print<T: serde::Serialize>(value: &T) {
    let mut out = std::io::stdout().lock();
    let _ = writeln!(out, "{}", serde_json::to_string(value).unwrap_or_default());
    let _ = out.flush();
}
