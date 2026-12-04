//! Two clients asking for the same exclusive name: one wins, the other holds nothing.

use std::time::Duration;

use rgproc::client::ClientError;
use rgproc::id::BootId;
use rgproc::resource::Claim;
use rgproc::resource::NameMode;
use rgproc::resource::Offer;
use rgproc::server::state_machine::MemberPhase;
use rgproc::server::state_machine::Rejection;

use crate::support::Cluster;
use crate::support::Mode;
use crate::support::Who;
use crate::support::name;

#[tokio::test]
async fn successful_empty_name_lookups_keep_the_cluster_and_revision() {
    let cluster = Cluster::start(1, Duration::from_secs(10), Mode::Embedded).await;
    let client = cluster.client(Who::Observer);
    let absent = name("example.absent");
    let inspected = client.inspect_name(&absent).await.unwrap();
    let revision = inspected
        .view
        .revision
        .expect("the cluster applied its configuration");

    let exclusive = client.whereis_with_revision(&absent).await.unwrap();
    assert_eq!(exclusive.cluster, cluster.id);
    assert_eq!(exclusive.revision, Some(revision));
    assert_eq!(exclusive.value, None);

    let group = client.members_with_revision(&absent).await.unwrap();
    assert_eq!(group.cluster, cluster.id);
    assert_eq!(group.revision, Some(revision));
    assert!(group.value.is_empty());
}

const WINDOW: Duration = Duration::from_secs(5);

#[tokio::test]
async fn one_of_two_claims_of_the_same_name_wins_and_only_the_winner_is_routable() {
    let cluster = Cluster::start(3, WINDOW, Mode::Embedded).await;
    let archive = name("example.archive.writer");
    let holder = BootId::mint();
    let contender = BootId::mint();

    // Both ask. The directory commits the two commands in one order, and only the first
    // of them finds the name free.
    let (first, second) = {
        let directory = cluster.client(Who::Writer);
        let other = cluster.client(Who::Writer);
        let claims = [Claim::exclusive(&archive)];
        let (first, second) = tokio::join!(
            directory.register(holder, claims.clone()),
            other.register(contender, claims.clone()),
        );
        (first, second)
    };
    let (won, lost) = match (&first, &second) {
        (Ok(registration), Err(error)) => (registration, error),
        (Err(error), Ok(registration)) => (registration, error),
        _ => panic!("exactly one claim wins, got {first:?} and {second:?}"),
    };
    let winner_boot = if first.is_ok() { holder } else { contender };
    assert_eq!(
        *lost,
        ClientError::Rejected(Rejection::NameInUse {
            name: archive.clone(),
            holder: won.session()
        })
    );

    // The grant names the cluster, the name and a log position, and the holder is not
    // routable until it reports ready.
    let grant = won.grant(&archive).unwrap();
    assert_eq!(grant.cluster, cluster.id);
    assert_eq!(grant.name, archive);
    let observer = cluster.client(Who::Observer);
    assert_eq!(observer.whereis(&archive).await.unwrap(), None);
    let before_ready = observer.inspect_name(&archive).await.unwrap();
    assert_eq!(
        before_ready.view.names[0].members[0].phase,
        MemberPhase::Starting
    );

    // The holder activates its grant and finishes its startup reconciliation, then reports ready.
    let ready = won.ready([Offer::resource(&archive)]).await.unwrap();
    assert_eq!(
        ready.reply,
        rgproc::server::state_machine::CommandReply::Ready
    );
    assert!(
        ready.revision.get() > grant.index,
        "ready applies after the grant"
    );

    // A lookup returns the holder with its grant; the loser sees the same holder.
    let located = observer
        .whereis(&archive)
        .await
        .unwrap()
        .expect("the holder is ready");
    assert_eq!(located.session, won.session());
    assert_eq!(located.boot, winner_boot);
    assert_eq!(located.fence, *grant);
    assert!(
        located.endpoints.is_empty(),
        "a pure resource publishes no endpoint"
    );

    // The mode of the name is fixed: a group lookup on it is refused as the wrong mode.
    let error = observer.members(&archive).await.unwrap_err();
    assert!(matches!(
        error,
        rgproc::client::LookupError::WrongMode(mismatch) if mismatch.actual == NameMode::Exclusive
    ));
}
