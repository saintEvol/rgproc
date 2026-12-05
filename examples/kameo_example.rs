//! What the two example processes share: reading their configuration, reaching the
//! directory, starting the Kameo swarm, and answering with one JSON line.

mod example_config;
mod swarm_files;

pub use example_config::ExampleConfig;
pub use swarm_files::SwarmFiles;

use std::io::Write;
use std::path::Path;
use std::time::Duration;

use libp2p::Multiaddr;
use libp2p::PeerId;
use rgproc::client::DirectoryClient;
use rgproc::kameo_remote::KameoSwarm;
use rgproc::kameo_remote::SwarmConfig;
use rgproc::tls::PinnedTls;
use rgproc::tls::TlsIdentity;
use rgproc::tls::TlsTrust;

/// Read a file that holds PEM text.
pub fn read_pem(path: &Path) -> Result<String, String> {
    std::fs::read_to_string(path)
        .map_err(|error| format!("{} cannot be read: {error}", path.display()))
}

/// Trust the certificates of a PEM document.
pub fn trust(path: &Path) -> Result<TlsTrust, String> {
    TlsTrust::from_pem(&read_pem(path)?).map_err(|error| error.to_string())
}

/// The identity of a PEM certificate and its PEM key.
pub fn identity(certificate: &Path, private_key: &Path) -> Result<TlsIdentity, String> {
    TlsIdentity::from_pem(&read_pem(certificate)?, &read_pem(private_key)?)
        .map_err(|error| error.to_string())
}

/// Reach the directory of the configuration.
pub fn connect(config: &ExampleConfig) -> Result<DirectoryClient, String> {
    let trust = trust(&config.trusted)?;
    let identity = identity(&config.tls.certificate, &config.tls.private_key)?;
    let client = DirectoryClient::connect(
        config.cluster_id,
        config.seeds.clone(),
        PinnedTls::new(identity, trust),
    )
    .map_err(|error| error.to_string())?;
    Ok(client)
}

/// Start the Kameo swarm of the configuration. One request may take
/// `request_timeout` on the wire.
pub async fn start_swarm(
    config: &ExampleConfig,
    request_timeout: Duration,
) -> Result<KameoSwarm, String> {
    let mut trusted = Vec::new();
    for peer in &config.swarm.trusted {
        trusted.push(
            peer.parse::<PeerId>()
                .map_err(|_| format!("{peer:?} is not a peer id"))?,
        );
    }
    let listen = config
        .swarm
        .listen
        .parse::<Multiaddr>()
        .map_err(|_| format!("{:?} is not a multiaddr", config.swarm.listen))?;
    let swarm = KameoSwarm::start(SwarmConfig {
        peer_key: config.swarm.key.clone(),
        listen: vec![listen],
        advertised: Vec::new(),
        trusted_peers: trusted,
        request_timeout,
    })
    .await
    .map_err(|error| error.to_string())?;
    Ok(swarm)
}

/// Log what the process does to standard error, when `RUST_LOG` asks for it.
pub fn log() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .with_writer(std::io::stderr)
        .try_init();
}

/// Print one JSON line and flush it: another process reads the answer.
pub fn print<T: serde::Serialize>(value: &T) {
    let mut stdout = std::io::stdout().lock();
    let _ = writeln!(
        stdout,
        "{}",
        serde_json::to_string(value).unwrap_or_default()
    );
    let _ = stdout.flush();
}

/// Report a failure as one JSON line, and end with a failure.
pub fn failed(error: impl std::fmt::Display) -> std::process::ExitCode {
    print(&serde_json::json!({ "error": { "kind": "setup", "message": error.to_string() } }));
    std::process::ExitCode::FAILURE
}
