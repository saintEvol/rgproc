use std::path::PathBuf;
use std::process::ExitCode;

use rgproc::server::node::DirectoryNode;
use rgproc::server::node::NodeConfig;

use super::failed::failed;

/// Serve a voter until it is asked to stop, or until its Raft node stops.
pub(crate) async fn serve(config: &PathBuf) -> ExitCode {
    let config = match NodeConfig::load(config) {
        Ok(config) => config,
        Err(error) => return failed(error),
    };
    let node = match DirectoryNode::open(config).await {
        Ok(node) => node,
        Err(error) => return failed(error),
    };

    let (shutdown, stopped) = tokio::sync::watch::channel(false);
    tokio::spawn(async move {
        // The process ends on the usual termination signals.
        let terminate = async {
            let mut terminate =
                tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                    .expect("SIGTERM can be listened to");
            terminate.recv().await;
        };
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = terminate => {}
        }
        let _ = shutdown.send_replace(true);
    });

    let served = node.serve(stopped).await;
    node.shutdown().await;
    match served {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => failed(error),
    }
}
