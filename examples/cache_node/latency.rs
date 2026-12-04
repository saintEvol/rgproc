use serde::Serialize;

/// How long a kind of call took, over a number of calls.
///
/// The unit is the nanosecond: a read of a view that is ready is over in less than a
/// microsecond, which a coarser unit would round to nothing.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Latency {
    /// How many calls were timed.
    pub calls: u64,
    /// The middle call, in nanoseconds.
    pub p50_nanos: u64,
    /// The call that one in a hundred was slower than, in nanoseconds.
    pub p99_nanos: u64,
    /// The call that one in a thousand was slower than, in nanoseconds.
    pub p999_nanos: u64,
    /// The slowest call, in nanoseconds.
    pub max_nanos: u64,
}

impl Latency {
    /// The latency of the given call durations.
    pub fn of(mut nanos: Vec<u64>) -> Self {
        nanos.sort_unstable();
        let at = |fraction: f64| -> u64 {
            let last = nanos.len().saturating_sub(1) as f64;
            nanos[((last * fraction) as usize).min(nanos.len().saturating_sub(1))]
        };
        Self {
            calls: nanos.len() as u64,
            p50_nanos: at(0.50),
            p99_nanos: at(0.99),
            p999_nanos: at(0.999),
            max_nanos: *nanos.last().unwrap_or(&0),
        }
    }
}
