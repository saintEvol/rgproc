//! Lease and lifecycle: renew rounds, conditional reclamation, drain and close.

use rgproc::id::BootId;
use rgproc::id::Revision;
use rgproc::resource::Claim;
use rgproc::resource::Hold;
use rgproc::server::state_machine::Command;
use rgproc::server::state_machine::CommandReply;
use rgproc::server::state_machine::Effect;
use rgproc::server::state_machine::ExpiryMiss;
use rgproc::server::state_machine::MemberPhase;
use rgproc::server::state_machine::Rejection;
use rgproc::server::state_machine::SessionCommand;
use rgproc::server::state_machine::SessionPhase;

use crate::support::DirectoryFixture;
use crate::support::TestIds;
use crate::support::changed_names;
use crate::support::name;

#[test]
fn a_duplicate_renew_replays_its_receipt_and_does_not_extend_the_lease() {
    let ids = TestIds::regression();
    let mut fixture = DirectoryFixture::configured(&ids);
    let session = fixture.open("writer-a", BootId::mint());

    let renewed = fixture.renew(session, 1);
    let renewed_at = Revision::new(fixture.last_position());
    assert_eq!(
        renewed.reply,
        CommandReply::Renewed {
            revision: renewed_at
        }
    );
    assert_eq!(
        renewed.effects,
        vec![
            Effect::SessionChanged { session },
            Effect::LeaseObserved {
                session,
                revision: renewed_at
            }
        ]
    );

    // The reply was lost and the same round arrives again.
    let duplicate = fixture.renew(session, 1);
    assert_eq!(
        duplicate.reply,
        CommandReply::Renewed {
            revision: renewed_at
        }
    );
    assert!(duplicate.effects.is_empty());
    assert_eq!(
        fixture.state.revision(),
        Some(Revision::new(fixture.last_position()))
    );
    // Only a new round moves the lease.
    let next = fixture.renew(session, 2);
    assert_eq!(
        next.reply,
        CommandReply::Renewed {
            revision: Revision::new(fixture.last_position())
        }
    );
    assert_eq!(
        next.effects,
        vec![
            Effect::SessionChanged { session },
            Effect::LeaseObserved {
                session,
                revision: Revision::new(fixture.last_position())
            }
        ]
    );

    // A round older than the one in effect is answered with what is in effect, the
    // receipt of the latest renew, and extends nothing either.
    let old = fixture.renew(session, 1);
    assert_eq!(old.reply, next.reply);
    assert!(old.effects.is_empty());
}

#[test]
fn reclamation_hits_only_while_the_renew_revision_still_matches() {
    let ids = TestIds::regression();
    let mut fixture = DirectoryFixture::configured(&ids);
    let archive = name("example.archive.writer");
    let session = fixture.open("writer-a", BootId::mint());
    let opened_at = Revision::new(fixture.last_position());
    assert!(matches!(
        fixture.acquire(session, [Claim::exclusive(&archive)]).reply,
        CommandReply::Granted { .. }
    ));
    let renew_round_one = fixture.renew(session, 1);
    let renewed_at = Revision::new(fixture.last_position());
    assert!(matches!(
        renew_round_one.reply,
        CommandReply::Renewed { .. }
    ));

    // The proposal observed the lease before that renew: a later renew was applied
    // first, so it changes nothing.
    let missed = fixture.apply(Command::ExpireIf {
        session,
        expected_renew_revision: opened_at,
    });
    assert_eq!(
        missed.reply,
        CommandReply::ExpiryNotApplicable {
            reason: ExpiryMiss::RenewAdvanced
        }
    );
    assert!(missed.effects.is_empty());
    assert!(fixture.state.inspect(&archive).is_some());

    // The proposal that matches the current revision reclaims the whole session.
    let hit = fixture.apply(Command::ExpireIf {
        session,
        expected_renew_revision: renewed_at,
    });
    assert_eq!(hit.reply, CommandReply::Expired { session });
    assert!(hit.effects.contains(&Effect::SessionRemoved { session }));
    assert!(fixture.state.inspect(&archive).is_none());
    assert!(fixture.state.sessions().all(|view| view.session != session));

    // The session is gone: its commands no longer have any effect.
    let late = fixture.command(session, SessionCommand::Close);
    assert_eq!(late.reply, CommandReply::Rejected(Rejection::AlreadyClosed));
    let late_renew = fixture.renew(session, 2);
    assert_eq!(
        late_renew.reply,
        CommandReply::Rejected(Rejection::AlreadyClosed)
    );
    let again = fixture.apply(Command::ExpireIf {
        session,
        expected_renew_revision: renewed_at,
    });
    assert_eq!(
        again.reply,
        CommandReply::ExpiryNotApplicable {
            reason: ExpiryMiss::SessionClosed
        }
    );
}

#[test]
fn drain_withdraws_routing_keeps_the_grant_and_still_renews() {
    let ids = TestIds::regression();
    let mut fixture = DirectoryFixture::configured(&ids);
    let archive = name("example.archive.writer");
    let index = name("example.archive.index");
    let session = fixture.open("writer-a", BootId::mint());
    let CommandReply::Granted { grants } = fixture
        .acquire(
            session,
            [Claim::exclusive(&archive), Claim::exclusive(&index)],
        )
        .reply
    else {
        panic!("the claims are granted");
    };
    let publications = grants
        .iter()
        .map(|hold| rgproc::server::state_machine::Publication {
            hold: hold.clone(),
            endpoints: vec![],
        })
        .collect();
    fixture.command(session, SessionCommand::Ready { publications });
    assert!(fixture.state.lookup_exclusive(&archive).unwrap().is_some());

    let drained = fixture.command(session, SessionCommand::Drain);
    assert_eq!(drained.reply, CommandReply::Drained);
    // Names follow the order of the directory, which is by name.
    assert_eq!(
        changed_names(&drained),
        vec![index.clone(), archive.clone()]
    );

    // Routing is withdrawn for every name, while each grant stays with its holder.
    assert_eq!(fixture.state.lookup_exclusive(&archive), Ok(None));
    let member = &fixture.state.inspect(&archive).unwrap().members[0];
    assert_eq!(member.phase, MemberPhase::Draining);
    assert_eq!(member.fence, grants[0].fence);
    assert_eq!(
        fixture.state.inspect(&index).unwrap().members[0].phase,
        MemberPhase::Draining
    );

    // Draining is one-way, but the session keeps renewing while work finishes.
    let renewed = fixture.renew(session, 1);
    assert!(matches!(renewed.reply, CommandReply::Renewed { .. }));
    let ready_again = fixture.command(
        session,
        SessionCommand::Ready {
            publications: vec![rgproc::server::state_machine::Publication {
                hold: Hold::new(archive.clone(), grants[0].fence.clone()),
                endpoints: vec![],
            }],
        },
    );
    assert_eq!(
        ready_again.reply,
        CommandReply::Rejected(Rejection::Draining)
    );
    let more = fixture.command(
        session,
        SessionCommand::AcquireAll {
            claims: vec![Claim::exclusive(&name("example.more"))],
        },
    );
    assert_eq!(more.reply, CommandReply::Rejected(Rejection::Draining));

    // Close releases every name.
    let closed = fixture.command(session, SessionCommand::Close);
    assert_eq!(closed.reply, CommandReply::Closed);
    assert!(fixture.state.inspect(&archive).is_none());
    assert!(fixture.state.inspect(&index).is_none());
    assert!(fixture.state.sessions().all(|view| view.session != session));
}

#[test]
fn a_session_of_another_start_is_another_session_and_its_close_leaves_the_holder_untouched() {
    let ids = TestIds::regression();
    let mut fixture = DirectoryFixture::configured(&ids);
    let archive = name("example.archive.writer");
    let session = fixture.open("writer-a", BootId::mint());
    fixture.acquire(session, [Claim::exclusive(&archive)]);
    let other = fixture.open("writer-b", BootId::mint());

    let stranger = fixture.command(other, SessionCommand::Close);
    assert_eq!(stranger.reply, CommandReply::Closed);
    // Closing its own empty session leaves the holder untouched.
    assert!(fixture.state.inspect(&archive).is_some());
    assert_eq!(fixture.state.sessions().count(), 1);
    assert_eq!(
        fixture.state.revision(),
        Some(Revision::new(fixture.last_position()))
    );
}

#[test]
fn the_phase_of_a_session_and_its_members_are_visible_to_inspection() {
    let ids = TestIds::regression();
    let mut fixture = DirectoryFixture::configured(&ids);
    let archive = name("example.archive.writer");
    let session = fixture.open("writer-a", BootId::mint());
    let CommandReply::Granted { grants } =
        fixture.acquire(session, [Claim::exclusive(&archive)]).reply
    else {
        panic!("the claim is granted");
    };
    assert_eq!(
        fixture.state.sessions().next().unwrap().phase,
        SessionPhase::Open
    );

    let ready = fixture.command(
        session,
        SessionCommand::Ready {
            publications: vec![rgproc::server::state_machine::Publication {
                hold: grants[0].clone(),
                endpoints: vec![],
            }],
        },
    );
    assert_eq!(ready.reply, CommandReply::Ready);
    let view = fixture.state.view();
    assert_eq!(view.names.len(), 1);
    assert_eq!(view.names[0].members[0].phase, MemberPhase::Ready);
    assert_eq!(view.revision, Some(Revision::new(fixture.last_position())));
}
