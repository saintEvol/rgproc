use std::path::PathBuf;
use std::process::ExitCode;

use rgproc::client::AdminClient;
use rgproc::client::AdminError;
use rgproc::server::node::BootstrapConfig;

use super::failed::failed;
use super::management_client::management_client;

/// Send one management request through the node a bootstrap configuration names.
pub(crate) async fn manage<F, R, T>(config: &PathBuf, request: F) -> ExitCode
where
    F: FnOnce(AdminClient) -> T,
    T: std::future::Future<Output = Result<R, AdminError>>,
{
    let loaded = match BootstrapConfig::load(config) {
        Ok(loaded) => loaded,
        Err(error) => return failed(error),
    };
    let (client, voters) = match management_client(loaded) {
        Ok(ready) => ready,
        Err(error) => return failed(error),
    };
    let _ = voters;
    match request(client.admin()).await {
        Ok(_) => ExitCode::SUCCESS,
        Err(error) => failed(error),
    }
}
