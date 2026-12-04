use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;

use rgproc::server::node::BootstrapConfig;
use rgproc::server::state_machine::LeasePolicy;

use super::failed::failed;
use super::management_client::management_client;

/// Form a cluster through one node that is already listening.
pub(crate) async fn bootstrap(config: &PathBuf) -> ExitCode {
    let loaded = match BootstrapConfig::load(config) {
        Ok(loaded) => loaded,
        Err(error) => return failed(error),
    };
    let window = Duration::from_millis(loaded.observe_window_ms);
    let lease = match LeasePolicy::new(window) {
        Ok(lease) => lease,
        Err(error) => return failed(error),
    };
    let (client, voters) = match management_client(loaded) {
        Ok(ready) => ready,
        Err(error) => return failed(error),
    };
    match client.admin().bootstrap(lease, voters).await {
        Ok(voters) => {
            println!("formed the cluster with voters {voters:?}");
            ExitCode::SUCCESS
        }
        Err(error) => failed(error),
    }
}
