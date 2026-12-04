//! `gprocd` as a deployment runs it: three voters `serve`, the operator forms the
//! cluster and changes its voters through the node a configuration names.

use std::time::Duration;

use rgproc::id::NodeId;

use crate::support::Cluster;
use crate::support::Mode;
use crate::support::Who;
use crate::support::await_condition;
use crate::support::gprocd;
use crate::support::name;
use crate::support::register_ready;
use crate::support::stderr;
use crate::support::stdout;
use crate::support::write_bootstrap_config;

const WINDOW: Duration = Duration::from_secs(10);
const SOON: Duration = Duration::from_secs(20);

#[tokio::test]
async fn gprocd_forms_a_cluster_and_changes_its_voters_through_the_node_it_is_told() {
    // Three voters listen on volumes that are still empty. Nothing formed the cluster.
    let mut cluster = Cluster::prepare(4, WINDOW, Mode::Processes);
    for voter in 1..=3 {
        cluster.start_voter(voter).await;
    }
    cluster.await_listeners().await;
    let forming = write_bootstrap_config(
        &cluster,
        "bootstrap.toml",
        1,
        cluster.endpoints_of(&[1, 2, 3]),
    );

    // The operator forms the cluster through one node that is already listening.
    let formed = gprocd("bootstrap", &forming, &[]).await;
    assert!(
        formed.status.success(),
        "gprocd bootstrap failed: {}",
        stderr(&formed)
    );
    assert!(
        stdout(&formed).contains("formed the cluster with voters"),
        "gprocd bootstrap said: {}",
        stdout(&formed)
    );
    cluster.await_leader().await;

    // The directory arbitrates: a name is claimed and found.
    let archive = name("example.archive.writer");
    let holder = register_ready(&cluster, Who::Writer, &archive).await;
    let observer = cluster.client(Who::Observer);
    let found = || async {
        observer
            .whereis(&archive)
            .await
            .unwrap()
            .is_some_and(|located| located.session == holder.session())
    };
    assert!(found().await);

    // Sent again, it changes nothing and is accepted: a bootstrap whose reply was lost.
    let again = gprocd("bootstrap", &forming, &[]).await;
    assert!(
        again.status.success(),
        "gprocd bootstrap sent again failed: {}",
        stderr(&again)
    );

    // Another initial configuration is refused, and the cluster stays as it is.
    let other = write_bootstrap_config(&cluster, "other.toml", 2, cluster.endpoints_of(&[1, 2]));
    let refused = gprocd("bootstrap", &other, &[]).await;
    assert!(
        !refused.status.success(),
        "gprocd bootstrap formed the cluster a second time: {}",
        stdout(&refused)
    );
    assert!(
        stderr(&refused).contains("BootstrapConflict"),
        "{}",
        stderr(&refused)
    );
    assert!(found().await);

    // A fourth voter starts on its volume, and joins: first as a learner, then as one
    // of the voters. The commands reach the cluster through the second voter.
    cluster.start_voter(4).await;
    cluster.await_listeners().await;
    let joining = cluster.voter(4);
    let managing = write_bootstrap_config(&cluster, "manage.toml", 2, Vec::new());
    let added = gprocd(
        "add-learner",
        &managing,
        &[
            "--node-id",
            "4",
            "--raft-addr",
            &joining.config.raft_listen,
            "--client-addr",
            joining.client_addr(),
        ],
    )
    .await;
    assert!(
        added.status.success(),
        "gprocd add-learner failed: {}",
        stderr(&added)
    );
    let changed = gprocd(
        "change-voters",
        &managing,
        &["--voters", "1", "2", "3", "4"],
    )
    .await;
    assert!(
        changed.status.success(),
        "gprocd change-voters failed: {}",
        stderr(&changed)
    );
    let four = vec![
        NodeId::new(1),
        NodeId::new(2),
        NodeId::new(3),
        NodeId::new(4),
    ];
    await_condition("every voter applied the four", SOON, || async {
        let statuses =
            futures::future::join_all((1..=4).map(|voter| cluster.status_of(voter))).await;
        statuses
            .iter()
            .all(|status| matches!(status, Some(status) if status.voters == four))
    })
    .await;

    // The holder went on holding its name through it.
    assert!(found().await);
}
