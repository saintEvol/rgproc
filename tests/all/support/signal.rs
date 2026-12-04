//! Stopping a child process the way an operator stops a node.

use tokio::process::Command;

/// Send the signal `name`, such as `TERM`, to the process `pid`, and wait for it.
pub(crate) async fn signal(pid: u32, name: &str) {
    let _ = Command::new("kill")
        .arg(format!("-{name}"))
        .arg(pid.to_string())
        .status()
        .await;
}
