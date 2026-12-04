use rgproc::client::DirectoryClient;
use rgproc::protocol::VoterEndpoint;
use rgproc::server::node::BootstrapConfig;
use rgproc::tls::PinnedTls;
use rgproc::tls::TlsIdentity;
use rgproc::tls::TlsTrust;

/// The client a management request goes through.
///
/// It reaches the cluster through one node, which names the leader when it is not the
/// leader itself. The node does not need the list of voters for that, so the bootstrap
/// configuration may carry none here.
pub(crate) fn management_client(
    config: BootstrapConfig,
) -> Result<(DirectoryClient, Vec<VoterEndpoint>), String> {
    let BootstrapConfig {
        cluster_id,
        target,
        voters,
        tls,
        trusted_certificate,
        ..
    } = config;
    let read = |path: &std::path::Path| {
        std::fs::read_to_string(path)
            .map_err(|error| format!("{} cannot be read: {error}", path.display()))
    };
    let identity = TlsIdentity::from_pem(&read(&tls.certificate)?, &read(&tls.private_key)?)
        .map_err(|error| error.to_string())?;
    let trust =
        TlsTrust::from_pem(&read(&trusted_certificate)?).map_err(|error| error.to_string())?;
    let client = DirectoryClient::connect(cluster_id, [target], PinnedTls::new(identity, trust))
        .map_err(|error| error.to_string())?;
    Ok((client, voters))
}
