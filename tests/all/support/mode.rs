//! How the voters of a test cluster run.

/// How the voters of a cluster run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Mode {
    /// Embedded in the test process.
    Embedded,
    /// As `gprocd serve` child processes.
    Processes,
}
