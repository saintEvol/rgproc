//! The configuration a deployment hands to `gprocd bootstrap`, `gprocd add-learner` and
//! `gprocd change-voters`.

use std::path::PathBuf;

use rgproc::protocol::VoterEndpoint;
use rgproc::server::node::BootstrapConfig;

use crate::support::Cluster;
use crate::support::Who;

/// Write the configuration through which the admin manages the cluster, talking to the
/// voter `target`.
///
/// `voters` is what a `bootstrap` forms the cluster with; the other commands need none.
///
/// The management client trusts every voter of the cluster: a node that is not the
/// leader names the leader, and the request goes on to it.
pub(crate) fn write(
    cluster: &Cluster,
    file: &str,
    target: u64,
    voters: Vec<VoterEndpoint>,
) -> PathBuf {
    let admin = cluster
        .principals()
        .write_pem(&cluster.directory)
        .remove(&Who::Admin)
        .expect("the admin is a principal");
    let config = BootstrapConfig {
        cluster_id: cluster.id,
        observe_window_ms: cluster.lease.observe_window().as_millis() as u64,
        target: cluster.voter(target).client_addr().to_owned(),
        voters,
        tls: admin,
        trusted_certificate: cluster.write_voters_pem(),
    };
    let path = cluster.directory.join(file);
    std::fs::write(
        &path,
        toml::to_string(&config).expect("the configuration is TOML"),
    )
    .expect("the configuration is written");
    path
}
