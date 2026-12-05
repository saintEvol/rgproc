//! Cluster configuration and the opening of sessions.

use rgproc::id::BootId;
use rgproc::id::ClusterId;
use rgproc::id::Principal;
use rgproc::id::RenewRound;
use rgproc::id::SessionId;
use rgproc::server::state_machine::Command;
use rgproc::server::state_machine::CommandReply;
use rgproc::server::state_machine::Effect;
use rgproc::server::state_machine::LeasePolicy;
use rgproc::server::state_machine::Rejection;

use crate::support::DirectoryFixture;
use crate::support::TestIds;

fn window(secs: u64) -> LeasePolicy {
    LeasePolicy::new(std::time::Duration::from_secs(secs)).unwrap()
}

#[test]
fn no_session_opens_before_the_cluster_is_configured() {
    let mut fixture = DirectoryFixture::unconfigured();

    let refused = fixture.apply(Command::Open {
        holder: None,
        principal: Principal::parse("writer-a").unwrap(),
        boot: BootId::mint(),
    });

    assert_eq!(
        refused.reply,
        CommandReply::Rejected(Rejection::NotConfigured)
    );
    assert!(refused.effects.is_empty());
    assert_eq!(fixture.state.sessions().count(), 0);
    assert_eq!(fixture.state.cluster(), None);
}

#[test]
fn the_configuration_is_fixed_once_and_the_same_values_are_accepted_again() {
    let ids = TestIds::regression();
    let mut fixture = DirectoryFixture::configured(&ids);
    assert_eq!(fixture.state.cluster(), Some(ids.cluster));
    assert_eq!(fixture.state.lease_policy(), Some(window(15)));

    // A bootstrap whose reply was lost repeats the same values.
    let repeated = fixture.apply(Command::ConfigureCluster {
        cluster: ids.cluster,
        lease: window(15),
    });
    assert_eq!(repeated.reply, CommandReply::ClusterConfigured);
    assert!(repeated.effects.is_empty());

    let other_cluster = fixture.apply(Command::ConfigureCluster {
        cluster: ClusterId::mint(),
        lease: window(15),
    });
    assert_eq!(
        other_cluster.reply,
        CommandReply::Rejected(Rejection::ClusterAlreadyConfigured {
            cluster: ids.cluster
        })
    );
    let other_window = fixture.apply(Command::ConfigureCluster {
        cluster: ids.cluster,
        lease: window(30),
    });
    assert_eq!(
        other_window.reply,
        CommandReply::Rejected(Rejection::ClusterAlreadyConfigured {
            cluster: ids.cluster
        })
    );
    assert_eq!(fixture.state.lease_policy(), Some(window(15)));
}

#[test]
fn the_first_open_of_a_start_mints_a_session_from_the_log_position() {
    let ids = TestIds::regression();
    let mut fixture = DirectoryFixture::configured(&ids);
    let boot = BootId::mint();

    let opened = fixture.apply(Command::Open {
        holder: None,
        principal: Principal::parse("writer-a").unwrap(),
        boot,
    });
    let opened_at = fixture.last_position();

    let CommandReply::Opened { session, lease, .. } = opened.reply else {
        panic!("the Open opens a session");
    };
    assert_eq!(
        session,
        SessionId::from_log_position(ids.cluster, opened_at)
    );
    assert_eq!(lease, window(15));
    assert_eq!(
        opened.effects,
        vec![
            Effect::SessionChanged { session },
            Effect::LeaseObserved {
                session,
                revision: rgproc::id::Revision::new(opened_at)
            }
        ]
    );
    assert_eq!(fixture.state.sessions().next().unwrap().boot, boot);
}

#[test]
fn a_repeated_open_for_the_same_start_returns_the_open_session_and_observes_it_anew() {
    let ids = TestIds::regression();
    let mut fixture = DirectoryFixture::configured(&ids);
    let boot = BootId::mint();
    let principal = Principal::parse("writer-a").unwrap();
    let CommandReply::Opened { session, .. } = fixture
        .apply(Command::Open {
            holder: None,
            principal: principal.clone(),
            boot,
        })
        .reply
    else {
        panic!("the Open opens a session")
    };

    // A renew moves the lease of the session: round two is effective, with no round
    // one before it. Its first round, arriving after that, is older than the one in
    // effect and extends nothing.
    let observed = |at: u64| {
        vec![
            Effect::SessionChanged { session },
            Effect::LeaseObserved {
                session,
                revision: rgproc::id::Revision::new(at),
            },
        ]
    };
    let renew = |fixture: &mut DirectoryFixture, round: u64| {
        fixture.apply(Command::Renew {
            proof: None,
            session,
            principal: principal.clone(),
            round: RenewRound::new(round),
        })
    };
    let round_two = renew(&mut fixture, 2);
    assert_eq!(round_two.effects, observed(fixture.last_position()));
    // A round older than the one in effect is answered as that one was.
    let stale = renew(&mut fixture, 1);
    assert_eq!(stale.reply, round_two.reply);
    assert!(stale.effects.is_empty());

    // The same `Open` again returns the same session, and observes it anew, as a renew
    // does: the caller anchors the lease to the first send of its own call, and the
    // window of the directory for the session runs from this entry. This is a new
    // entry that observes the session, not the first `Open` applied over again.
    let repeated = fixture.apply(Command::Open {
        holder: None,
        principal: principal.clone(),
        boot,
    });
    assert_eq!(
        repeated.reply,
        CommandReply::Opened {
            session,
            lease: window(15),
            holder: None
        }
    );
    let repeated_at = fixture.last_position();
    assert_eq!(
        repeated.effects,
        vec![
            Effect::SessionChanged { session },
            Effect::LeaseObserved {
                session,
                revision: rgproc::id::Revision::new(repeated_at)
            }
        ]
    );
    assert_eq!(fixture.state.sessions().count(), 1);
    assert_eq!(
        fixture.state.sessions().next().unwrap().renew_revision,
        rgproc::id::Revision::new(repeated_at),
        "the lease of the session is anchored where it was last observed"
    );

    // The `Open` is a driver taking the session: its rounds start again, and its
    // first renew is effective, not the duplicate of a round of the driver before.
    let again = renew(&mut fixture, 1);
    assert_eq!(
        again.reply,
        CommandReply::Renewed {
            revision: rgproc::id::Revision::new(fixture.last_position())
        }
    );
    assert_eq!(again.effects, observed(fixture.last_position()));

    // Another start, or another principal, is another session.
    let next_start = fixture.apply(Command::Open {
        holder: None,
        principal,
        boot: BootId::mint(),
    });
    assert!(
        matches!(next_start.reply, CommandReply::Opened { session: other, .. } if other != session)
    );
    let next_principal = fixture.apply(Command::Open {
        holder: None,
        principal: Principal::parse("writer-b").unwrap(),
        boot,
    });
    assert!(
        matches!(next_principal.reply, CommandReply::Opened { session: other, .. } if other != session)
    );
    assert_eq!(fixture.state.sessions().count(), 3);
}
