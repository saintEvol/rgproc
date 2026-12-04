//! What the two example processes need: certificates, peer keys and one configuration
//! file each, for one directory cluster.

use std::path::Path;
use std::path::PathBuf;

use libp2p::PeerId;
use libp2p::identity::Keypair;
use rgproc::resource::ResourceName;
use rgproc::server::node::TlsFiles;

use crate::support::Cluster;
use crate::support::Who;
use crate::support::name;

/// The exclusive name the example service holds.
const RESOURCE: &str = "example.service";

/// The principal the caller of the service presents itself as.
const CALLER: &str = "observer";

/// A service process and a caller process, with the files a deployment writes for them.
///
/// Each has its own peer key, and trusts only the peer of the other.
#[derive(Debug)]
pub(crate) struct Pair {
    pub(crate) resource: ResourceName,
    pub(crate) service_config: PathBuf,
    pub(crate) caller_config: PathBuf,
}

impl Pair {
    /// Write the files of both processes for `cluster`.
    pub(crate) fn prepare(cluster: &Cluster) -> Self {
        let directory = tempfile::tempdir()
            .expect("a directory for the files")
            .keep();
        let identities = cluster.principals().write_pem(&directory);
        let voters = cluster.write_voters_pem();
        let seeds: Vec<String> = cluster
            .voters
            .iter()
            .map(|voter| quoted(voter.client_addr()))
            .collect();
        let (service_key, service_peer) = write_peer_key(&directory, "service");
        let (caller_key, caller_peer) = write_peer_key(&directory, "caller");

        // The service claims the name, so it presents a principal that may; the caller
        // only looks the name up.
        let service_config = directory.join("service.toml");
        std::fs::write(
            &service_config,
            config(
                cluster,
                &seeds,
                &voters,
                &identities[&Who::Writer],
                &service_key,
                &[caller_peer],
                caller_peer,
            ),
        )
        .unwrap();
        let caller_config = directory.join("caller.toml");
        std::fs::write(
            &caller_config,
            config(
                cluster,
                &seeds,
                &voters,
                &identities[&Who::Observer],
                &caller_key,
                &[service_peer],
                caller_peer,
            ),
        )
        .unwrap();
        Self {
            resource: name(RESOURCE),
            service_config,
            caller_config,
        }
    }
}

/// The configuration file of one example process.
#[allow(clippy::too_many_arguments)]
fn config(
    cluster: &Cluster,
    seeds: &[String],
    voters: &Path,
    identity: &TlsFiles,
    peer_key: &Path,
    trusted: &[PeerId],
    caller_peer: PeerId,
) -> String {
    // The files of this directory are named relative to the file, as a deployment
    // writes them.
    let file = |path: &Path| quoted(path.file_name().expect("a file name").to_string_lossy());
    format!(
        "cluster_id = \"{}\"\n\
         resource = \"{RESOURCE}\"\n\
         seeds = [{}]\n\
         caller = \"{CALLER}\"\n\
         caller_peer = \"{caller_peer}\"\n\
         trusted = {}\n\
         \n\
         [tls]\n\
         certificate = {}\n\
         private_key = {}\n\
         \n\
         [swarm]\n\
         key = {}\n\
         listen = \"/ip4/127.0.0.1/tcp/0\"\n\
         trusted = [{}]\n",
        cluster.id,
        seeds.join(", "),
        quoted(voters.display().to_string()),
        file(&identity.certificate),
        file(&identity.private_key),
        file(peer_key),
        trusted
            .iter()
            .map(|peer| peer.to_string())
            .map(quoted)
            .collect::<Vec<_>>()
            .join(", "),
    )
}

/// A TOML basic string.
fn quoted(value: impl AsRef<str>) -> String {
    format!("\"{}\"", value.as_ref())
}

/// Write the file of a fresh peer key, and give the peer it belongs to.
fn write_peer_key(directory: &Path, who: &str) -> (PathBuf, PeerId) {
    let key = Keypair::generate_ed25519();
    let path = directory.join(format!("{who}.peer.key"));
    std::fs::write(&path, key.to_protobuf_encoding().expect("the key encodes")).unwrap();
    (path, PeerId::from(key.public()))
}
