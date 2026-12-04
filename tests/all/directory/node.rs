//! What a directory node refuses to open with: a configuration that could not work is a
//! mistake to report at start, not at the first request that fails.

use std::time::Duration;

use rgproc::server::node::DirectoryNode;
use rgproc::server::node::NodeError;

use crate::support::Cluster;
use crate::support::Mode;

const WINDOW: Duration = Duration::from_secs(5);

#[tokio::test]
async fn a_node_refuses_to_open_on_a_configuration_that_cannot_work() {
    let mut cluster = Cluster::prepare(1, WINDOW, Mode::Embedded);
    let config = &mut cluster.voters[0].config;

    // Two principals behind one certificate: nothing could tell which of them a
    // connection is.
    let again = config.principals[0].clone();
    let fingerprint = again.fingerprint;
    config.principals.push(again);
    let refused = DirectoryNode::open(config.clone())
        .await
        .err()
        .expect("a certificate is one principal");
    assert!(
        matches!(&refused, NodeError::PrincipalTwice { fingerprint: seen } if *seen == fingerprint),
        "got {refused:?}"
    );
    assert!(refused.to_string().contains(&fingerprint.to_string()));

    // No voter trusted: the node could take no Raft RPC from a peer, and send none.
    config.principals.pop();
    config.trusted_voters.clear();
    let refused = DirectoryNode::open(config.clone())
        .await
        .err()
        .expect("a voter trusts its peers");
    assert!(
        matches!(refused, NodeError::NoTrustedVoters),
        "got {refused:?}"
    );
}
