use serde::Serialize;

use rgproc::cache::CacheError;

use super::output::print;
use super::reply_error::ReplyError;
use super::reply_error::refused;

/// The answer to one command: one JSON line.
///
/// `at_micros` is when the answer was written and `took_micros` how long the command
/// took, on the clock of this machine. Two processes of one machine compare them.
#[derive(Debug, Serialize)]
pub struct Answer<T> {
    pub id: u64,
    pub at_micros: u64,
    pub took_micros: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ok: Option<T>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<ReplyError>,
}

impl<T> Answer<T> {
    /// The answer that says what came of the command.
    pub fn done(id: u64, begun_micros: u64, outcome: Result<T, ReplyError>) -> Self {
        let at_micros = now_micros();
        let (ok, error) = match outcome {
            Ok(ok) => (Some(ok), None),
            Err(error) => (None, Some(error)),
        };
        Self {
            id,
            at_micros,
            took_micros: at_micros.saturating_sub(begun_micros),
            ok,
            error,
        }
    }
}

/// The time now, in microseconds since the Unix epoch.
pub fn now_micros() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|since| since.as_micros() as u64)
        .unwrap_or(0)
}

/// Answer a command with what came of it.
pub fn answer<T: serde::Serialize>(id: u64, begun: u64, outcome: Result<T, CacheError>) {
    print(&Answer::done(id, begun, outcome.map_err(refused)));
}
