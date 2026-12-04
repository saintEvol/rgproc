//! Forming a cluster: once. A cluster that exists is formed again only as it is, and
//! a node that is on its way into one is no cluster of its own.

use std::time::Duration;

use rgproc::client::AdminError;
use rgproc::protocol::AdminReply;
use rgproc::server::state_machine::LeasePolicy;

use crate::support::Cluster;
use crate::support::Mode;
use crate::support::ReplyBlackhole;
use crate::support::Who;
use crate::support::node_ids;

const WINDOW: Duration = Duration::from_secs(5);

#[tokio::test]
async fn a_cluster_that_exists_is_formed_again_only_as_it_is() {
    let cluster = Cluster::start(3, WINDOW, Mode::Embedded).await;
    let admin = cluster.client(Who::Admin).admin();

    // A bootstrap whose reply was lost is sent again with the same values, and is
    // accepted. It names the voters the cluster has.
    let again = admin.bootstrap(cluster.lease, cluster.endpoints()).await;
    assert_eq!(again, Ok(node_ids(&[1, 2, 3])));

    // Another lease window is refused: the cluster keeps the one it was configured
    // with, and says which.
    let refused = admin
        .bootstrap(
            LeasePolicy::new(Duration::from_secs(20)).unwrap(),
            cluster.endpoints(),
        )
        .await
        .unwrap_err();
    assert_eq!(
        refused,
        AdminError::Refused(AdminReply::AnotherLeasePolicy {
            lease: cluster.lease
        })
    );

    // Other voters are refused too, and the answer says which voters the cluster has.
    let refused = admin
        .bootstrap(cluster.lease, cluster.endpoints_of(&[1, 2]))
        .await
        .unwrap_err();
    assert_eq!(
        refused,
        AdminError::Refused(AdminReply::BootstrapConflict {
            voters: node_ids(&[1, 2, 3])
        })
    );

    // A voter named twice is refused before anything is done.
    let twice = vec![
        cluster.voter(1).endpoint(),
        cluster.voter(1).endpoint(),
        cluster.voter(3).endpoint(),
    ];
    let refused = admin.bootstrap(cluster.lease, twice).await.unwrap_err();
    assert!(matches!(
        refused,
        AdminError::Refused(AdminReply::MembershipRefused { .. })
    ));

    // None of it changed the cluster.
    let again = admin.bootstrap(cluster.lease, cluster.endpoints()).await;
    assert_eq!(again, Ok(node_ids(&[1, 2, 3])));
}

#[tokio::test]
async fn a_node_that_granted_a_vote_and_knows_no_membership_sends_a_bootstrap_on() {
    // Three voters. The second is reached for Raft through a proxy, so that what the
    // leader appends to it can be kept from it.
    let mut cluster = Cluster::prepare(3, WINDOW, Mode::Embedded);
    cluster.start_every_voter().await;
    cluster.await_listeners().await;
    let second = ReplyBlackhole::start(cluster.voter(2).raft_addr());

    // The first voter forms the cluster. The second grants it a vote: the first request
    // it is asked is the pre-vote, the second the vote, and from the third on nothing
    // reaches it, the appends of the leader with the membership. Should the leader go
    // for good then, the second stays a node that voted in the cluster and knows no
    // member of it.
    second.hold_requests_from(3);
    let mut voters = cluster.endpoints_of(&[1, 2, 3]);
    voters[1].raft_addr = second.address.clone();
    let former = cluster.client_with_seeds(Who::Admin, [cluster.voter(1).client_addr().to_owned()]);
    assert_eq!(
        former.admin().bootstrap(cluster.lease, voters).await,
        Ok(node_ids(&[1, 2, 3]))
    );
    let status = cluster
        .status_of(2)
        .await
        .expect("the second voter answers");
    assert!(
        status.voters.is_empty(),
        "the second voter learned the membership: {:?}",
        status.voters
    );

    // A bootstrap that reaches that node first is no conflict with a cluster of
    // nobody. The node knows no leader to send it to, so the client asks the next
    // seed, which leads, and the cluster is formed again as it is.
    let admin = cluster.client_with_seeds(
        Who::Admin,
        [
            cluster.voter(2).client_addr().to_owned(),
            cluster.voter(1).client_addr().to_owned(),
        ],
    );
    assert_eq!(
        admin
            .admin()
            .bootstrap(cluster.lease, cluster.endpoints())
            .await,
        Ok(node_ids(&[1, 2, 3]))
    );
}
