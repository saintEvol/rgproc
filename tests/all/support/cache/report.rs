//! What a test reads in the answers the example process prints.

use serde_json::Value;
use serde_json::json;

/// The text a `get` answered, or `None` when the view has no such key.
pub(crate) fn text(answer: &Value) -> Option<&str> {
    answer["ok"].as_str()
}

/// The cursor an answer names, as text.
pub(crate) fn cursor_of(answer: &Value) -> &str {
    answer["ok"]["cursor"]
        .as_str()
        .expect("the answer names a cursor")
}

/// When the command behind an answer was begun, on the clock of the machine.
pub(crate) fn begun_at(answer: &Value) -> u64 {
    answer["at_micros"]
        .as_u64()
        .unwrap()
        .saturating_sub(answer["took_micros"].as_u64().unwrap())
}

/// The middle and the tail of sorted numbers.
pub(crate) fn tail(sorted: &[u64]) -> Value {
    let at = |fraction: f64| sorted[((sorted.len().saturating_sub(1)) as f64 * fraction) as usize];
    json!({
        "calls": sorted.len(),
        "p50_micros": at(0.50),
        "p99_micros": at(0.99),
        "max_micros": sorted[sorted.len() - 1],
    })
}

/// Say a measurement, for the record of the delivery.
pub(crate) fn measure(what: &str, value: Value) {
    eprintln!("MEASURE {what} {value}");
}
