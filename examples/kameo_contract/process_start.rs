use serde::Serialize;

use rgproc::id::BootId;

/// The process start a report comes from.
///
/// Every start of a process mints its own boot id, and its peer follows from its key.
/// Two processes differ in both, and so do two starts of the same process.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ProcessStart {
    /// The peer of the Kameo swarm of the process, as base58.
    pub peer: String,
    pub boot: BootId,
}
