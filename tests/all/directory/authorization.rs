//! What a principal may do is fixed by its capabilities, and decided before anything
//! enters the log: holding exclusive names, registering into groups and managing the
//! cluster are granted separately.

use std::time::Duration;

use rgproc::client::AdminError;
use rgproc::client::ClientError;
use rgproc::client::ClientTimings;
use rgproc::client::DirectoryClient;
use rgproc::id::BootId;
use rgproc::id::NodeId;
use rgproc::protocol::Capability;
use rgproc::protocol::Refusal;
use rgproc::resource::Claim;

use crate::support::Cluster;
use crate::support::Mode;
use crate::support::TestIdentity;
use crate::support::Who;
use crate::support::name;

const WINDOW: Duration = Duration::from_secs(5);

/// The refusal of a request that needs `capability`.
fn forbidden(capability: Capability) -> ClientError {
    ClientError::Refused(Refusal::Forbidden { capability })
}

/// The refusal of a management request, which needs the `Admin` capability.
fn not_an_admin() -> AdminError {
    AdminError::NotAllowed(Refusal::Forbidden {
        capability: Capability::Admin,
    })
}

#[tokio::test]
async fn a_principal_claims_only_what_its_capabilities_allow() {
    let cluster = Cluster::start(3, WINDOW, Mode::Embedded).await;
    let archive = name("example.archive.writer");
    let pool = name("example.workers");

    // Holding an exclusive name and registering into a group are granted separately.
    let worker = cluster.client(Who::Worker);
    assert_eq!(
        worker
            .register(BootId::mint(), [Claim::exclusive(&archive)])
            .await
            .unwrap_err(),
        forbidden(Capability::Exclusive)
    );
    let writer = cluster.client(Who::Writer);
    assert_eq!(
        writer
            .register(BootId::mint(), [Claim::group_member(&pool)])
            .await
            .unwrap_err(),
        forbidden(Capability::Group)
    );
    // A principal that may claim nothing is refused either way.
    let observer = cluster.client(Who::Observer);
    assert_eq!(
        observer
            .register(BootId::mint(), [Claim::exclusive(&archive)])
            .await
            .unwrap_err(),
        forbidden(Capability::Exclusive)
    );
    assert_eq!(
        observer
            .register(BootId::mint(), [Claim::group_member(&pool)])
            .await
            .unwrap_err(),
        forbidden(Capability::Group)
    );

    // Nothing was created under either name.
    for held in [&archive, &pool] {
        let view = observer.inspect_name(held).await.unwrap();
        assert!(view.view.names.is_empty(), "{held} was created");
    }

    // What a principal may do, it does.
    let registration = writer
        .register(BootId::mint(), [Claim::exclusive(&archive)])
        .await
        .expect("the principal may hold an exclusive name");
    assert_eq!(registration.holds().len(), 1);
}

#[tokio::test]
async fn every_claim_of_a_batch_needs_a_capability_the_principal_holds() {
    let cluster = Cluster::start(3, WINDOW, Mode::Embedded).await;
    let archive = name("example.archive.writer");
    let pool = name("example.workers");

    // A principal that may only register into groups puts the group claim first and an
    // exclusive claim after it. The batch is refused as a whole, for the claim it may
    // not make.
    let refused = cluster
        .client(Who::Worker)
        .register(
            BootId::mint(),
            [Claim::group_member(&pool), Claim::exclusive(&archive)],
        )
        .await
        .unwrap_err();
    assert_eq!(refused, forbidden(Capability::Exclusive));

    // The other way round: a principal that may only hold exclusive names appends a
    // group claim.
    let refused = cluster
        .client(Who::Writer)
        .register(
            BootId::mint(),
            [Claim::exclusive(&archive), Claim::group_member(&pool)],
        )
        .await
        .unwrap_err();
    assert_eq!(refused, forbidden(Capability::Group));

    // Neither name was created by a refused batch.
    let observer = cluster.client(Who::Observer);
    for held in [&archive, &pool] {
        let view = observer.inspect_name(held).await.unwrap();
        assert!(
            view.view.names.is_empty(),
            "{held} was created by a refused batch"
        );
    }

    // A principal that holds both capabilities claims both in one batch.
    let registration = cluster
        .client(Who::Admin)
        .register(
            BootId::mint(),
            [Claim::group_member(&pool), Claim::exclusive(&archive)],
        )
        .await
        .expect("both claims are within what the principal may do");
    assert_eq!(registration.holds().len(), 2);
}

#[tokio::test]
async fn only_a_principal_with_the_admin_capability_manages_the_cluster() {
    let mut cluster = Cluster::prepare(3, WINDOW, Mode::Embedded);
    cluster.start_every_voter().await;
    cluster.await_listeners().await;
    let first_three = vec![NodeId::new(1), NodeId::new(2), NodeId::new(3)];

    // Nobody without the capability forms the cluster, adds a learner or changes the
    // voters. Each is refused before the body of the request is read.
    for who in [Who::Writer, Who::Worker, Who::Observer] {
        let admin = cluster.client(who).admin();
        assert_eq!(
            admin
                .bootstrap(cluster.lease, cluster.endpoints())
                .await
                .unwrap_err(),
            not_an_admin(),
            "{who:?} forms the cluster"
        );
        assert_eq!(
            admin
                .add_learner(cluster.voter(1).endpoint())
                .await
                .unwrap_err(),
            not_an_admin(),
            "{who:?} adds a learner"
        );
        assert_eq!(
            admin.change_voters([NodeId::new(1)]).await.unwrap_err(),
            not_an_admin(),
            "{who:?} changes the voters"
        );
    }
    // The cluster is still not formed: nothing was applied, and it has no voters.
    let status = cluster.status_of(1).await.unwrap();
    assert_eq!(status.applied, None);
    assert!(status.voters.is_empty());

    // The principal with the capability forms it.
    cluster.form().await;
    cluster.await_leader().await;

    // Once formed, the others still cannot change its voters.
    assert_eq!(
        cluster
            .client(Who::Writer)
            .admin()
            .change_voters([NodeId::new(1)])
            .await
            .unwrap_err(),
        not_an_admin()
    );
    for voter in 1..=3 {
        assert_eq!(cluster.status_of(voter).await.unwrap().voters, first_three);
    }
}

#[tokio::test]
async fn a_certificate_no_principal_is_configured_for_gets_no_answer() {
    let cluster = Cluster::start(1, WINDOW, Mode::Embedded).await;

    // The client listener admits the certificates of its principals and no others: a
    // certificate nobody is configured for fails the handshake, and is answered nothing,
    // not even the status of the node.
    let stranger = TestIdentity::self_signed();
    let client = DirectoryClient::connect_with_timings(
        cluster.id,
        [cluster.voter(1).client_addr().to_owned()],
        stranger.tls(&cluster.node_trust),
        ClientTimings {
            operation_timeout: Duration::from_millis(300),
            ..ClientTimings::default()
        },
    )
    .expect("the client is set up");
    assert!(matches!(
        client.status().await,
        Err(rgproc::client::LookupError::Unavailable(_))
    ));
    // The same request of a configured principal is answered.
    let status = cluster.client(Who::Observer).status().await;
    assert_eq!(status.unwrap().node_id, NodeId::new(1));
}
