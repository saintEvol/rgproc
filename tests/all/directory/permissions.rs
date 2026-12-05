//! The exact names a principal may claim: given by the deployment over the management
//! path, kept through a restart, and enforced wherever the principal registers.

use std::time::Duration;

use rgproc::client::AdminError;
use rgproc::client::ClientError;
use rgproc::client::PrincipalPermissions;
use rgproc::id::BootId;
use rgproc::id::Principal;
use rgproc::protocol::AdminReply;
use rgproc::protocol::Capability;
use rgproc::protocol::Refusal;
use rgproc::resource::Claim;
use rgproc::resource::NameMode;
use rgproc::server::state_machine::InvalidRequest;
use rgproc::server::state_machine::Rejection;

use crate::support::Cluster;
use crate::support::Mode;
use crate::support::Who;
use crate::support::name;

const WINDOW: Duration = Duration::from_secs(5);

fn writer() -> Principal {
    Principal::parse("writer").unwrap()
}

fn not_permitted(resource: &str, mode: NameMode) -> ClientError {
    ClientError::Rejected(Rejection::ClaimNotPermitted {
        name: name(resource),
        mode,
    })
}

#[tokio::test]
async fn a_named_principal_claims_through_any_seed_only_what_it_was_granted() {
    let cluster = Cluster::start(3, WINDOW, Mode::Embedded).await;
    let archive = name("example.archive.writer");
    let trading = name("example.trading");
    let admin = cluster.client(Who::Admin).admin();

    // Before the deployment gives any permissions, the principal is not named.
    assert_eq!(
        admin.claim_permissions(&writer()).await.unwrap(),
        PrincipalPermissions {
            revision: None,
            grants: None
        }
    );

    // The deployment grants the writer one exact name, and reads the same back.
    let given = admin
        .set_claim_permissions(&writer(), None, [Claim::exclusive(&archive)])
        .await
        .unwrap();
    assert!(given.revision.is_some(), "a change was made");
    assert_eq!(given.grants, Some(vec![Claim::exclusive(&archive)]));
    assert_eq!(admin.claim_permissions(&writer()).await.unwrap(), given);

    // The writer registers through another seed than the deployment talks to, and
    // claims what it was granted.
    let other_seed = cluster.voter(3).client_addr().to_owned();
    let through_another = cluster.client_with_seeds(Who::Writer, [other_seed]);
    let held = through_another
        .register(BootId::mint(), [Claim::exclusive(&archive)])
        .await
        .expect("a granted name is claimed");
    held.close().await.unwrap();

    // A name it was not granted: refused whole, and the name is not created.
    let refused = through_another
        .register(BootId::mint(), [Claim::exclusive(&trading)])
        .await
        .unwrap_err();
    assert_eq!(
        refused,
        not_permitted("example.trading", NameMode::Exclusive)
    );

    // The granted name in another mode. The writer does not hold the group capability,
    // so that is refused before anything enters the log, as it always was.
    let refused = through_another
        .register(BootId::mint(), [Claim::group_member(&archive)])
        .await
        .unwrap_err();
    assert_eq!(
        refused,
        ClientError::Refused(Refusal::Forbidden {
            capability: Capability::Group
        })
    );

    // A batch that mixes a granted name with one that is not: refused for the one that
    // is not, and neither is taken.
    let refused = through_another
        .register(
            BootId::mint(),
            [Claim::exclusive(&archive), Claim::exclusive(&trading)],
        )
        .await
        .unwrap_err();
    assert_eq!(
        refused,
        not_permitted("example.trading", NameMode::Exclusive)
    );
    let observer = cluster.client(Who::Observer);
    for unheld in [&archive, &trading] {
        let view = observer.inspect_name(unheld).await.unwrap();
        assert!(view.view.names.is_empty(), "{unheld} was taken");
    }

    // A principal the permissions do not name is held to its capabilities alone.
    let administrator = Principal::parse("admin").unwrap();
    let held = cluster
        .client(Who::Admin)
        .register(BootId::mint(), [Claim::exclusive(&trading)])
        .await
        .expect("the principal is not named by the permissions");
    held.close().await.unwrap();

    // A principal that holds both capabilities is told by the permissions alone that a
    // granted name is not granted in another mode. The position to name is the one the
    // last change of any principal answered.
    admin
        .set_claim_permissions(&administrator, given.revision, [Claim::exclusive(&archive)])
        .await
        .unwrap();
    let refused = cluster
        .client(Who::Admin)
        .register(BootId::mint(), [Claim::group_member(&archive)])
        .await
        .unwrap_err();
    assert_eq!(
        refused,
        not_permitted("example.archive.writer", NameMode::Group)
    );
    let view = cluster
        .client(Who::Observer)
        .inspect_name(&archive)
        .await
        .unwrap();
    assert!(
        view.view.names.is_empty(),
        "{archive} was created as a group"
    );
}

#[tokio::test]
async fn a_change_that_arrives_after_another_was_made_is_refused_and_changes_nothing() {
    let cluster = Cluster::start(1, WINDOW, Mode::Embedded).await;
    let archive = name("example.archive.writer");
    let trading = name("example.trading");
    let admin = cluster.client(Who::Admin).admin();

    let first = admin
        .set_claim_permissions(&writer(), None, [Claim::exclusive(&archive)])
        .await
        .unwrap();

    // A change made from the position before any, as one that arrives late is: it would
    // overwrite the first, so it is refused and told where the permissions are.
    let late = admin
        .set_claim_permissions(&writer(), None, [Claim::exclusive(&trading)])
        .await
        .unwrap_err();
    assert_eq!(
        late,
        AdminError::Refused(AdminReply::StalePermissions {
            current: first.revision
        })
    );
    assert_eq!(admin.claim_permissions(&writer()).await.unwrap(), first);

    // From the position it read, the change is made.
    let second = admin
        .set_claim_permissions(&writer(), first.revision, [Claim::exclusive(&trading)])
        .await
        .unwrap();
    assert_ne!(second.revision, first.revision);
    assert_eq!(second.grants, Some(vec![Claim::exclusive(&trading)]));

    // Sent again after its reply was lost: answered with the permissions as they are.
    let again = admin
        .set_claim_permissions(&writer(), first.revision, [Claim::exclusive(&trading)])
        .await
        .unwrap();
    assert_eq!(again, second);

    // The claims follow the permissions as they now are.
    let writer = cluster.client(Who::Writer);
    assert_eq!(
        writer
            .register(BootId::mint(), [Claim::exclusive(&archive)])
            .await
            .unwrap_err(),
        not_permitted("example.archive.writer", NameMode::Exclusive)
    );
    let held = writer
        .register(BootId::mint(), [Claim::exclusive(&trading)])
        .await
        .unwrap();
    held.close().await.unwrap();
}

#[tokio::test]
async fn a_list_that_names_one_name_twice_is_refused_and_names_no_grants() {
    let cluster = Cluster::start(1, WINDOW, Mode::Embedded).await;
    let archive = name("example.archive.writer");
    let admin = cluster.client(Who::Admin).admin();

    let refused = admin
        .set_claim_permissions(
            &writer(),
            None,
            [Claim::exclusive(&archive), Claim::group_member(&archive)],
        )
        .await
        .unwrap_err();
    assert_eq!(
        refused,
        AdminError::Refused(AdminReply::InvalidPermissions {
            reason: InvalidRequest::DuplicateName {
                name: archive.clone()
            }
        })
    );
    assert_eq!(
        admin.claim_permissions(&writer()).await.unwrap(),
        PrincipalPermissions {
            revision: None,
            grants: None
        }
    );
}

#[tokio::test]
async fn only_a_principal_with_the_admin_capability_reads_or_gives_the_permissions() {
    let cluster = Cluster::start(1, WINDOW, Mode::Embedded).await;
    let archive = name("example.archive.writer");
    let not_an_admin = || {
        AdminError::NotAllowed(Refusal::Forbidden {
            capability: Capability::Admin,
        })
    };

    for who in [Who::Writer, Who::Worker, Who::Observer] {
        // The principal asks about itself, which changes nothing if nobody listens.
        let admin = cluster.client(who).admin();
        assert_eq!(
            admin.claim_permissions(&writer()).await.unwrap_err(),
            not_an_admin(),
            "{who:?} reads the permissions"
        );
        assert_eq!(
            admin
                .set_claim_permissions(&writer(), None, [Claim::exclusive(&archive)])
                .await
                .unwrap_err(),
            not_an_admin(),
            "{who:?} gives the permissions"
        );
    }
    // Nothing was made.
    assert_eq!(
        cluster
            .client(Who::Admin)
            .admin()
            .claim_permissions(&writer())
            .await
            .unwrap(),
        PrincipalPermissions {
            revision: None,
            grants: None
        }
    );
}

#[tokio::test]
async fn the_permissions_are_kept_through_a_restart() {
    let mut cluster = Cluster::start(1, WINDOW, Mode::Embedded).await;
    let trading = name("example.trading");
    let given = cluster
        .client(Who::Admin)
        .admin()
        .set_claim_permissions(&writer(), None, [])
        .await
        .unwrap();
    let revision = given.revision.expect("a change was made");

    cluster.stop_voter(1).await;
    cluster.start_voter(1).await;
    cluster.await_listeners().await;
    cluster.await_leader().await;

    // The permissions the voter kept on disk are the ones it enforces.
    let admin = cluster.client(Who::Admin).admin();
    let kept = admin.claim_permissions(&writer()).await.unwrap();
    assert_eq!(kept.revision, Some(revision));
    assert_eq!(kept.grants, Some(Vec::new()));
    assert_eq!(
        cluster
            .client(Who::Writer)
            .register(BootId::mint(), [Claim::exclusive(&trading)])
            .await
            .unwrap_err(),
        not_permitted("example.trading", NameMode::Exclusive)
    );
}
