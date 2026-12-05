//! The binding of a session to the key of its process start, and the proof that every
//! command and renew of the session carries.

use rgproc::holder::BootKey;
use rgproc::id::BootId;
use rgproc::id::CommandSeq;
use rgproc::id::Principal;
use rgproc::id::RenewRound;
use rgproc::id::Revision;
use rgproc::resource::Claim;
use rgproc::server::state_machine::Command;
use rgproc::server::state_machine::CommandReply;
use rgproc::server::state_machine::Effect;
use rgproc::server::state_machine::Located;
use rgproc::server::state_machine::MemberPhase;
use rgproc::server::state_machine::Publication;
use rgproc::server::state_machine::Rejection;
use rgproc::server::state_machine::SessionCommand;

use crate::support::DirectoryFixture;
use crate::support::TestIds;
use crate::support::name;

const WRITER: &str = "writer";

fn writer() -> Principal {
    Principal::parse(WRITER).unwrap()
}

fn invalid() -> CommandReply {
    CommandReply::Rejected(Rejection::ProofInvalid)
}

fn lease(fixture: &DirectoryFixture) -> rgproc::server::state_machine::LeasePolicy {
    fixture
        .state
        .lease_policy()
        .expect("the cluster is configured")
}

fn opened(
    session: rgproc::id::SessionId,
    lease: rgproc::server::state_machine::LeasePolicy,
    key: &BootKey,
) -> CommandReply {
    CommandReply::Opened {
        session,
        lease,
        holder: Some(key.public()),
    }
}

#[test]
fn an_open_binds_the_session_to_the_key_of_its_start_and_no_other_key_replaces_it() {
    let ids = TestIds::regression();
    let mut fixture = DirectoryFixture::configured(&ids);
    let boot = BootId::mint();
    let session = fixture.open(WRITER, boot);
    let key = fixture.key(session).unwrap().clone();
    let lease = lease(&fixture);

    // The Open said which key the session is bound to. The same Open again, with the
    // key of the start, returns the session that is already open.
    let again = fixture.apply(Command::Open {
        principal: writer(),
        boot,
        holder: Some(key.public()),
    });
    assert_eq!(again.reply, opened(session, lease, &key));

    // Another key, for all that it is the same principal and the same start: refused,
    // and nothing of the session changes.
    let other = BootKey::from_seed([99; 32]);
    let refused = fixture.apply(Command::Open {
        principal: writer(),
        boot,
        holder: Some(other.public()),
    });
    assert_eq!(
        refused.reply,
        CommandReply::Rejected(Rejection::HolderMismatch)
    );
    assert!(refused.effects.is_empty());
    assert_eq!(fixture.state.sessions().count(), 1);
    let view = fixture.state.sessions().next().unwrap();
    assert_eq!(view.session, session);

    // The binding is the one it was: the key of the start signs for the session.
    let archive = name("example.archive.writer");
    assert!(matches!(
        fixture.acquire(session, [Claim::exclusive(&archive)]).reply,
        CommandReply::Granted { .. }
    ));
}

#[test]
fn another_process_of_the_same_principal_cannot_command_renew_or_close_the_session() {
    let ids = TestIds::regression();
    let mut fixture = DirectoryFixture::configured(&ids);
    let archive = name("example.archive.writer");
    let session = fixture.open(WRITER, BootId::mint());
    fixture.acquire(session, [Claim::exclusive(&archive)]);
    // A process that presents the same certificate and knows the start id and the
    // session id, and holds a key of its own.
    let impostor = BootKey::from_seed([98; 32]);

    // A renew without a proof, and one the key of the impostor made: both refused, and
    // the lease moves for neither.
    let before = fixture.state.sessions().next().unwrap().renew_revision;
    let bare = fixture.renew_unproven(session, 1);
    assert_eq!(bare.reply, invalid());
    assert!(bare.effects.is_empty());
    let forged = fixture.apply(Command::Renew {
        session,
        principal: writer(),
        round: RenewRound::FIRST,
        proof: Some(impostor.sign_renew(session, RenewRound::FIRST)),
    });
    assert_eq!(forged.reply, invalid());
    assert!(forged.effects.is_empty());
    assert_eq!(
        fixture.state.sessions().next().unwrap().renew_revision,
        before
    );

    // A close, without a proof and with one of the impostor: refused, and the session
    // is open still and holds its name.
    let bare = fixture.command_unproven(session, SessionCommand::Close);
    assert_eq!(bare.reply, invalid());
    assert!(bare.effects.is_empty());
    let forged = fixture.apply(Command::Session {
        session,
        principal: writer(),
        seq: CommandSeq::new(2),
        body: SessionCommand::Close,
        proof: Some(impostor.sign_command(session, CommandSeq::new(2), &SessionCommand::Close)),
    });
    assert_eq!(forged.reply, invalid());
    assert!(forged.effects.is_empty());
    assert_eq!(fixture.state.sessions().count(), 1);
    assert_eq!(fixture.state.inspect(&archive).unwrap().members.len(), 1);

    // The refusals were recorded nowhere: the number the impostor asked under is free,
    // and the command of the holder under it is applied.
    let drained = fixture.command(session, SessionCommand::Drain);
    assert_eq!(drained.reply, CommandReply::Drained);
    assert_eq!(drained.effects[0], Effect::SessionChanged { session });

    // The renew of the holder extends the lease, and its close ends the session.
    let renewed = fixture.renew(session, 1);
    assert_eq!(
        renewed.reply,
        CommandReply::Renewed {
            revision: Revision::new(fixture.last_position())
        }
    );
    assert_eq!(
        fixture.command(session, SessionCommand::Close).reply,
        CommandReply::Closed
    );
    assert_eq!(fixture.state.sessions().count(), 0);
}

#[test]
fn a_proof_is_for_one_session_one_purpose_and_one_content() {
    let ids = TestIds::regression();
    let mut fixture = DirectoryFixture::configured(&ids);
    let archive = name("example.archive.writer");
    let pool = name("example.workers");

    // Two sessions of one principal, bound to one key.
    let key = BootKey::from_seed([97; 32]);
    let left = fixture.open_bound(WRITER, BootId::mint(), Some(key.public()));
    let right = fixture.open_bound(WRITER, BootId::mint(), Some(key.public()));
    fixture.sign_with(left, key.clone());
    fixture.sign_with(right, key.clone());
    fixture.acquire(left, [Claim::exclusive(&archive)]);
    fixture.acquire(right, [Claim::exclusive(&pool)]);
    let seq = CommandSeq::new(2);
    let drain = SessionCommand::Drain;

    // It proves the command it was made for.
    let proven = fixture.apply(Command::Session {
        session: left,
        principal: writer(),
        seq,
        body: drain.clone(),
        proof: Some(key.sign_command(left, seq, &drain)),
    });
    assert_eq!(proven.reply, CommandReply::Drained);

    // Not the same command of the other session, for all that it is the same key.
    let other_session = fixture.apply(Command::Session {
        session: right,
        principal: writer(),
        seq,
        body: drain.clone(),
        proof: Some(key.sign_command(left, seq, &drain)),
    });
    assert_eq!(other_session.reply, invalid());

    // Not another content under the same number of a session.
    let other_content = fixture.apply(Command::Session {
        session: right,
        principal: writer(),
        seq,
        body: SessionCommand::Close,
        proof: Some(key.sign_command(right, seq, &drain)),
    });
    assert_eq!(other_content.reply, invalid());

    // Not a renew, which is another purpose.
    let renew = fixture.apply(Command::Renew {
        session: right,
        principal: writer(),
        round: RenewRound::FIRST,
        proof: Some(key.sign_command(right, seq, &drain)),
    });
    assert_eq!(renew.reply, invalid());
    assert_eq!(fixture.state.sessions().count(), 2);
}

#[test]
fn a_session_from_before_the_binding_is_bound_by_a_repeated_open_that_presents_a_key() {
    let ids = TestIds::regression();
    let mut fixture = DirectoryFixture::configured(&ids);
    let archive = name("example.archive.writer");
    let boot = BootId::mint();
    let lease = lease(&fixture);

    // An entry from before sessions were bound: the session takes what it is sent
    // without a proof, as it did then.
    let session = fixture.open_unbound(WRITER, boot);
    assert!(matches!(
        fixture.acquire(session, [Claim::exclusive(&archive)]).reply,
        CommandReply::Granted { .. }
    ));
    assert!(matches!(
        fixture.renew(session, 1).reply,
        CommandReply::Renewed { .. }
    ));

    // A repeated Open presents the key of the start: the session takes it.
    let key = BootKey::from_seed([96; 32]);
    let bound = fixture.apply(Command::Open {
        principal: writer(),
        boot,
        holder: Some(key.public()),
    });
    assert_eq!(bound.reply, opened(session, lease, &key));
    assert_eq!(
        bound.effects,
        vec![
            Effect::SessionChanged { session },
            Effect::LeaseObserved {
                session,
                revision: Revision::new(fixture.last_position())
            }
        ]
    );

    // From now on it takes nothing without a proof of that key.
    let bare = fixture.command_unproven(session, SessionCommand::Drain);
    assert_eq!(bare.reply, invalid());
    assert!(bare.effects.is_empty());

    // An Open of the old form, with no key, leaves the binding as it is.
    let legacy = fixture.apply(Command::Open {
        principal: writer(),
        boot,
        holder: None,
    });
    assert_eq!(legacy.reply, opened(session, lease, &key));

    // With a proof of the key it took, the command is applied.
    let seq = CommandSeq::new(2);
    let drain = fixture.apply(Command::Session {
        session,
        principal: writer(),
        seq,
        body: SessionCommand::Drain,
        proof: Some(key.sign_command(session, seq, &SessionCommand::Drain)),
    });
    assert_eq!(drain.reply, CommandReply::Drained);
}

#[test]
fn a_lookup_says_who_is_behind_the_holder() {
    let ids = TestIds::regression();
    let mut fixture = DirectoryFixture::configured(&ids);
    let archive = name("example.archive.writer");
    let workers = name("example.workers");
    let boot = BootId::mint();
    let session = fixture.open(WRITER, boot);
    let key = fixture.key(session).unwrap().public();
    let CommandReply::Granted { grants } = fixture
        .acquire(
            session,
            [Claim::exclusive(&archive), Claim::group_member(&workers)],
        )
        .reply
    else {
        panic!("the claims are granted")
    };
    fixture.command(
        session,
        SessionCommand::Ready {
            publications: grants
                .iter()
                .map(|hold| Publication {
                    hold: hold.clone(),
                    endpoints: Vec::new(),
                })
                .collect(),
        },
    );
    let revision = Revision::new(fixture.last_position());

    // The exclusive lookup and the group lookup both name the principal, the start, the
    // session, the phase and the key. The grants are in the order of the claims.
    let mut expected = Located {
        revision,
        session,
        boot,
        principal: writer(),
        phase: MemberPhase::Ready,
        holder: Some(key),
        fence: grants[0].fence.clone(),
        endpoints: Vec::new(),
    };
    assert_eq!(
        fixture.state.lookup_exclusive(&archive),
        Ok(Some(expected.clone()))
    );
    expected.fence = grants[1].fence.clone();
    assert_eq!(fixture.state.lookup_group(&workers), Ok(vec![expected]));

    // So does an inspection.
    let view = fixture.state.inspect(&archive).unwrap();
    assert_eq!(view.members[0].principal, writer());
    assert_eq!(view.members[0].holder, Some(key));
    assert_eq!(view.members[0].phase, MemberPhase::Ready);

    // A session bound to no key shows none, and its principal all the same.
    let unbound = fixture.open_unbound(WRITER, BootId::mint());
    let pool = name("example.pool");
    fixture.acquire(unbound, [Claim::group_member(&pool)]);
    let view = fixture.state.inspect(&pool).unwrap();
    assert_eq!(view.members[0].principal, writer());
    assert_eq!(view.members[0].holder, None);
}
