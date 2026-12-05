//! Command identity `(SessionId, seq)`: replaying the original reply, and refusing a
//! reused, stale or skipped sequence number. Old sessions and old fences are refused.

use std::time::Duration;

use rgproc::id::BootId;
use rgproc::id::CommandSeq;
use rgproc::id::Principal;
use rgproc::id::Revision;
use rgproc::resource::Claim;
use rgproc::resource::GrantFence;
use rgproc::resource::Hold;
use rgproc::server::state_machine::Command;
use rgproc::server::state_machine::CommandReply;
use rgproc::server::state_machine::DirectoryState;
use rgproc::server::state_machine::LeasePolicy;
use rgproc::server::state_machine::MemberPhase;
use rgproc::server::state_machine::Publication;
use rgproc::server::state_machine::Rejection;
use rgproc::server::state_machine::SessionCommand;

use crate::support::DirectoryFixture;
use crate::support::TestIds;
use crate::support::name;

fn claim_exclusive(resource: &rgproc::resource::ResourceName) -> SessionCommand {
    SessionCommand::AcquireAll {
        claims: vec![Claim::exclusive(resource)],
    }
}

fn ready(resource: &rgproc::resource::ResourceName, fence: GrantFence) -> SessionCommand {
    SessionCommand::Ready {
        publications: vec![Publication {
            hold: Hold::new(resource.clone(), fence),
            endpoints: vec![],
        }],
    }
}

#[test]
fn a_resend_of_the_same_command_replays_the_original_grant_and_changes_nothing() {
    let ids = TestIds::regression();
    let mut fixture = DirectoryFixture::configured(&ids);
    let archive = name("example.archive.writer");
    let session = fixture.open("writer-a", BootId::mint());

    let first = fixture.sequence(session, CommandSeq::FIRST, claim_exclusive(&archive));
    let CommandReply::Granted { grants } = first.reply.clone() else {
        panic!("the claim is granted");
    };
    let first_position = fixture.last_position();

    // The reply was lost: the same identity and the same content come again.
    let resend = fixture.sequence(session, CommandSeq::FIRST, claim_exclusive(&archive));

    assert_eq!(resend.reply, CommandReply::Granted { grants });
    assert!(resend.effects.is_empty());
    assert_eq!(fixture.last_position(), first_position + 1);
    assert_eq!(fixture.state.inspect(&archive).unwrap().members.len(), 1);
}

#[test]
fn a_determinate_refusal_is_kept_and_replayed_like_a_success() {
    let ids = TestIds::regression();
    let mut fixture = DirectoryFixture::configured(&ids);
    let archive = name("example.archive.writer");
    let holder = fixture.open("holder", BootId::mint());
    fixture.acquire(holder, [Claim::exclusive(&archive)]);
    let contender = fixture.open("contender", BootId::mint());

    let first = fixture.sequence(contender, CommandSeq::FIRST, claim_exclusive(&archive));
    let resend = fixture.sequence(contender, CommandSeq::FIRST, claim_exclusive(&archive));

    let refused = CommandReply::Rejected(Rejection::NameInUse {
        name: archive.clone(),
        holder,
    });
    assert_eq!(first.reply, refused);
    assert_eq!(resend.reply, refused);
    // A confirmed refusal stays final for that attempt: the contender cannot retry the
    // same sequence number with content that would be granted.
    let other = name("example.other");
    let changed = fixture.sequence(contender, CommandSeq::FIRST, claim_exclusive(&other));
    assert_eq!(
        changed.reply,
        CommandReply::Rejected(Rejection::SequenceReused {
            seq: CommandSeq::FIRST
        })
    );
    assert!(fixture.state.inspect(&other).is_none());
}

#[test]
fn reusing_the_current_sequence_number_with_another_content_is_refused() {
    let ids = TestIds::regression();
    let mut fixture = DirectoryFixture::configured(&ids);
    let archive = name("example.archive.writer");
    let other = name("example.other");
    let session = fixture.open("writer-a", BootId::mint());
    fixture.acquire(session, [Claim::exclusive(&archive)]);

    let reused = fixture.sequence(session, CommandSeq::FIRST, claim_exclusive(&other));

    assert_eq!(
        reused.reply,
        CommandReply::Rejected(Rejection::SequenceReused {
            seq: CommandSeq::FIRST
        })
    );
    assert!(fixture.state.inspect(&other).is_none());

    // The record still answers the content that was really applied, with its grant.
    let original = fixture.sequence(session, CommandSeq::FIRST, claim_exclusive(&archive));
    assert!(matches!(original.reply, CommandReply::Granted { .. }));
}

#[test]
fn a_stale_or_a_skipped_sequence_number_is_refused_and_nothing_is_applied() {
    let ids = TestIds::regression();
    let mut fixture = DirectoryFixture::configured(&ids);
    let archive = name("example.archive.writer");
    let session = fixture.open("writer-a", BootId::mint());
    let CommandReply::Granted { grants } =
        fixture.acquire(session, [Claim::exclusive(&archive)]).reply
    else {
        panic!("the claim is granted");
    };

    // The next expected number is 2: 4 skips ahead. Had it been applied, the name would
    // be ready.
    let skipped = fixture.sequence(
        session,
        CommandSeq::new(4),
        ready(&archive, grants[0].fence.clone()),
    );
    assert_eq!(
        skipped.reply,
        CommandReply::Rejected(Rejection::SequenceGap {
            seq: CommandSeq::new(4),
            expected: CommandSeq::new(2)
        })
    );

    // Number 1 is the current one with another content.
    let reused = fixture.sequence(session, CommandSeq::FIRST, SessionCommand::Close);
    assert_eq!(
        reused.reply,
        CommandReply::Rejected(Rejection::SequenceReused {
            seq: CommandSeq::FIRST
        })
    );

    // The number 2 is applied, which puts number 1 below the current one.
    let applied = fixture.command(session, ready(&archive, grants[0].fence.clone()));
    assert_eq!(applied.reply, CommandReply::Ready);
    let stale = fixture.sequence(session, CommandSeq::FIRST, SessionCommand::Close);
    assert_eq!(
        stale.reply,
        CommandReply::Rejected(Rejection::StaleSequence {
            seq: CommandSeq::FIRST
        })
    );

    // None of them closed the session or republished the name.
    let view = fixture.state.inspect(&archive).unwrap();
    assert_eq!(view.members[0].session, session);
    assert_eq!(fixture.state.sessions().count(), 1);
}

#[test]
fn a_command_of_a_closed_session_is_refused_as_already_closed() {
    let ids = TestIds::regression();
    let mut fixture = DirectoryFixture::configured(&ids);
    let archive = name("example.archive.writer");
    let session = fixture.open("writer-a", BootId::mint());
    let CommandReply::Granted { grants } =
        fixture.acquire(session, [Claim::exclusive(&archive)]).reply
    else {
        panic!("the claim is granted");
    };

    let closed = fixture.command(session, SessionCommand::Close);
    assert_eq!(closed.reply, CommandReply::Closed);

    // Retrying the Close of the session that already ended reports it instead of
    // replaying the receipt.
    let retried = fixture.sequence(session, CommandSeq::new(2), SessionCommand::Close);
    assert_eq!(
        retried.reply,
        CommandReply::Rejected(Rejection::AlreadyClosed)
    );

    let late_ready = fixture.sequence(
        session,
        CommandSeq::new(2),
        ready(&archive, grants[0].fence.clone()),
    );
    assert_eq!(
        late_ready.reply,
        CommandReply::Rejected(Rejection::AlreadyClosed)
    );
    assert!(fixture.state.inspect(&archive).is_none());
}

#[test]
fn a_stale_fence_is_refused_and_cannot_publish_the_current_holder() {
    let ids = TestIds::regression();
    let mut fixture = DirectoryFixture::configured(&ids);
    let archive = name("example.archive.writer");
    let holder = fixture.open("holder", BootId::mint());
    let CommandReply::Granted { grants } =
        fixture.acquire(holder, [Claim::exclusive(&archive)]).reply
    else {
        panic!("the claim is granted");
    };
    let current = grants[0].fence.clone();

    // The grant of an earlier history of the name.
    let stale = GrantFence::new(ids.cluster, archive.clone(), current.index - 1);
    let refused = fixture.command(holder, ready(&archive, stale.clone()));

    assert_eq!(
        refused.reply,
        CommandReply::Rejected(Rejection::StaleFence {
            name: archive.clone(),
            presented: stale,
            current,
        })
    );
    assert_eq!(
        fixture.state.inspect(&archive).unwrap().members[0].phase,
        MemberPhase::Starting
    );
}

#[test]
fn the_same_log_gives_the_same_state_and_replies_on_every_replica() {
    let ids = TestIds::regression();
    let archive = name("example.archive.writer");
    let boot = BootId::mint();
    let log = [
        Command::ConfigureCluster {
            cluster: ids.cluster,
            lease: LeasePolicy::new(Duration::from_secs(15)).unwrap(),
        },
        Command::Open {
            holder: None,
            principal: Principal::parse("worker-a").unwrap(),
            boot,
        },
        Command::Session {
            proof: None,
            session: rgproc::id::SessionId::from_log_position(ids.cluster, 2),
            principal: Principal::parse("worker-a").unwrap(),
            seq: CommandSeq::FIRST,
            body: claim_exclusive(&archive),
        },
        Command::Renew {
            proof: None,
            session: rgproc::id::SessionId::from_log_position(ids.cluster, 2),
            principal: Principal::parse("worker-a").unwrap(),
            round: rgproc::id::RenewRound::FIRST,
        },
    ];

    let replay = |state: &mut DirectoryState| {
        log.iter()
            .enumerate()
            .map(|(position, command)| state.apply(position as u64 + 1, command))
            .collect::<Vec<_>>()
    };
    let mut left = DirectoryState::new();
    let mut right = DirectoryState::new();

    assert_eq!(replay(&mut left), replay(&mut right));
    assert_eq!(left, right);
    assert_eq!(left.revision(), Some(Revision::new(4)));
}

#[test]
fn a_principal_cannot_command_the_session_of_another() {
    let ids = TestIds::regression();
    let mut fixture = DirectoryFixture::configured(&ids);
    let archive = name("example.archive.writer");
    let holder = fixture.open("holder", BootId::mint());
    let CommandReply::Granted { grants } =
        fixture.acquire(holder, [Claim::exclusive(&archive)]).reply
    else {
        panic!("the claim is granted")
    };
    let stranger = Principal::parse("stranger").unwrap();
    let renew_revision_before = fixture.state.sessions().next().unwrap().renew_revision;

    // Session ids follow from log positions, so they are no secret. The principal is.
    let close = fixture.sequence_as(
        stranger.clone(),
        holder,
        CommandSeq::new(2),
        SessionCommand::Close,
    );
    assert_eq!(
        close.reply,
        CommandReply::Rejected(Rejection::NotSessionOwner)
    );
    let renew = fixture.apply(Command::Renew {
        proof: None,
        session: holder,
        principal: stranger.clone(),
        round: rgproc::id::RenewRound::FIRST,
    });
    assert_eq!(
        renew.reply,
        CommandReply::Rejected(Rejection::NotSessionOwner)
    );

    // Neither had an effect, and the holder keeps its grant and its sequence of numbers.
    let member = &fixture.state.inspect(&archive).unwrap().members[0];
    assert_eq!(member.fence, grants[0].fence);
    assert_eq!(
        fixture.state.sessions().next().unwrap().renew_revision,
        renew_revision_before
    );
    let own = fixture.sequence_as(
        Principal::parse("holder").unwrap(),
        holder,
        CommandSeq::new(2),
        ready(&archive, grants[0].fence.clone()),
    );
    assert_eq!(own.reply, CommandReply::Ready);
}
