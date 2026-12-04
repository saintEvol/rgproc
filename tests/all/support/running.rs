//! What runs a voter of a test cluster: a node embedded in the test process, or a
//! process.

use std::process::Child;
use std::sync::Arc;

use rgproc::server::node::DirectoryNode;
use tokio::sync::watch;
use tokio::task::JoinHandle;

/// How a voter runs.
pub(crate) enum Running {
    /// Embedded in the test process.
    Embedded {
        node: Arc<DirectoryNode>,
        stop: watch::Sender<bool>,
        served: JoinHandle<()>,
    },
    /// As a `gprocd serve` child process.
    Process { child: Child },
}
