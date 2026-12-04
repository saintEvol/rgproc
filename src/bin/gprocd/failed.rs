use std::process::ExitCode;

/// Report why the process ends, in a form an operator can act on.
pub(crate) fn failed(error: impl std::fmt::Display) -> ExitCode {
    eprintln!("gprocd: {error}");
    ExitCode::FAILURE
}
