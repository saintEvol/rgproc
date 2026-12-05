//! `SetClaimPermissions`, and the `AcquireAll` under it: a principal the permissions name
//! claims exactly the names granted to it, or nothing at all.

use std::collections::BTreeSet;

use rgproc::id::BootId;
use rgproc::id::Principal;
use rgproc::id::Revision;
use rgproc::resource::Claim;
use rgproc::resource::NameMode;
use rgproc::server::state_machine::Applied;
use rgproc::server::state_machine::Command;
use rgproc::server::state_machine::CommandReply;
use rgproc::server::state_machine::Effect;
use rgproc::server::state_machine::InvalidRequest;
use rgproc::server::state_machine::Rejection;
use rgproc::server::state_machine::SessionCommand;

use crate::support::DirectoryFixture;
use crate::support::TestIds;
use crate::support::changed_names;
use crate::support::name;

const WRITER: &str = "writer";

fn writer() -> Principal {
    Principal::parse(WRITER).unwrap()
}

fn not_permitted(resource: &str, mode: NameMode) -> CommandReply {
    CommandReply::Rejected(Rejection::ClaimNotPermitted {
        name: name(resource),
        mode,
    })
}

fn granted(reply: &CommandReply) -> bool {
    matches!(reply, CommandReply::Granted { .. })
}

/// Make `grants` the names the writer may claim, as a deployment does: from the
/// position the permissions are read at.
fn permit(fixture: &mut DirectoryFixture, grants: &[Claim]) -> Applied {
    let expected = fixture.state.permissions().revision();
    fixture.apply(Command::SetClaimPermissions {
        principal: writer(),
        expected,
        grants: grants.to_vec(),
    })
}

fn exclusive(resource: &str) -> Claim {
    Claim::exclusive(&name(resource))
}

/// The set of one grant.
fn only(resource: &Claim) -> BTreeSet<Claim> {
    [resource.clone()].into_iter().collect()
}

#[test]
fn a_principal_the_permissions_do_not_name_is_held_to_its_capabilities_alone() {
    let ids = TestIds::regression();
    let mut fixture = DirectoryFixture::configured(&ids);
    let archive = name("example.archive.writer");
    let trading = name("example.trading");

    // Before any permissions are given, the capabilities of the node configuration
    // alone decide.
    let first = fixture.open(WRITER, BootId::mint());
    assert!(granted(
        &fixture.acquire(first, [Claim::exclusive(&archive)]).reply
    ));

    // The permissions name another principal. That says nothing of the writer.
    let research = Principal::parse("research").unwrap();
    let named = fixture.apply(Command::SetClaimPermissions {
        principal: research.clone(),
        expected: None,
        grants: Vec::new(),
    });
    assert_eq!(
        named.reply,
        CommandReply::PermissionsSet {
            revision: Some(Revision::new(fixture.last_position()))
        }
    );
    assert_eq!(
        fixture.state.permissions().grants(&research),
        Some(&BTreeSet::new())
    );
    assert_eq!(fixture.state.permissions().grants(&writer()), None);

    // The writer claims what its capabilities allow, as it did.
    let second = fixture.open(WRITER, BootId::mint());
    assert!(granted(
        &fixture.acquire(second, [Claim::exclusive(&trading)]).reply
    ));
}

#[test]
fn a_named_principal_claims_the_names_granted_to_it_and_no_other() {
    let ids = TestIds::regression();
    let mut fixture = DirectoryFixture::configured(&ids);
    let archive = name("example.archive.writer");
    let trading = name("example.trading");
    assert_eq!(
        permit(&mut fixture, &[exclusive("example.archive.writer")]).reply,
        CommandReply::PermissionsSet {
            revision: Some(Revision::new(fixture.last_position()))
        }
    );

    // What was granted is claimed.
    let holder = fixture.open(WRITER, BootId::mint());
    assert!(granted(
        &fixture.acquire(holder, [Claim::exclusive(&archive)]).reply
    ));

    // Another session of the same principal asks for a name that was not granted: the
    // batch is refused, and the name is not created.
    let other = fixture.open(WRITER, BootId::mint());
    let refused = fixture.acquire(other, [Claim::exclusive(&trading)]);
    assert_eq!(
        refused.reply,
        not_permitted("example.trading", NameMode::Exclusive)
    );
    // The refusal is recorded as the reply of its number; it takes no name.
    assert!(changed_names(&refused).is_empty());
    assert!(fixture.state.inspect(&trading).is_none());

    // What one principal was refused, another may take: the permissions say nothing of
    // the trading role.
    let trading_role = fixture.open("trading-role", BootId::mint());
    assert!(granted(
        &fixture
            .acquire(trading_role, [Claim::exclusive(&trading)])
            .reply
    ));
}

#[test]
fn a_name_granted_in_one_mode_is_not_granted_in_another() {
    let ids = TestIds::regression();
    let mut fixture = DirectoryFixture::configured(&ids);
    let pool = name("example.workers");
    permit(&mut fixture, &[Claim::exclusive(&pool)]);

    // Granted as an exclusive name, asked for as a group: refused, and the name is not
    // created as a group.
    let writer = fixture.open(WRITER, BootId::mint());
    let refused = fixture.acquire(writer, [Claim::group_member(&pool)]);
    assert_eq!(
        refused.reply,
        not_permitted("example.workers", NameMode::Group)
    );
    assert!(fixture.state.inspect(&pool).is_none());

    // In the mode it was granted, it is claimed.
    assert!(granted(
        &fixture.acquire(writer, [Claim::exclusive(&pool)]).reply
    ));
}

#[test]
fn one_claim_that_is_not_granted_refuses_the_whole_batch_and_takes_no_name() {
    let ids = TestIds::regression();
    let mut fixture = DirectoryFixture::configured(&ids);
    let archive = name("example.archive.writer");
    let trading = name("example.trading");
    permit(&mut fixture, &[Claim::exclusive(&archive)]);

    // A granted name first, one that is not granted after it. A reader of the names in
    // the batch learns nothing from the order: the batch is refused for the claim that
    // is not granted, before anything is said of whether the other exists.
    let mixed = fixture.open(WRITER, BootId::mint());
    let refused = fixture.acquire(
        mixed,
        [Claim::exclusive(&archive), Claim::exclusive(&trading)],
    );
    assert_eq!(
        refused.reply,
        not_permitted("example.trading", NameMode::Exclusive)
    );
    // The refusal is recorded as the reply of its number; it takes no name.
    assert!(changed_names(&refused).is_empty());

    // Neither name was taken by the refused batch.
    assert!(fixture.state.inspect(&archive).is_none());
    assert!(fixture.state.inspect(&trading).is_none());
    let next = fixture.open(WRITER, BootId::mint());
    assert!(granted(
        &fixture.acquire(next, [Claim::exclusive(&archive)]).reply
    ));
}

#[test]
fn a_principal_granted_nothing_claims_nothing() {
    let ids = TestIds::regression();
    let mut fixture = DirectoryFixture::configured(&ids);
    let archive = name("example.archive.writer");

    // A principal the permissions name with an empty list.
    assert_eq!(
        permit(&mut fixture, &[]).reply,
        CommandReply::PermissionsSet {
            revision: Some(Revision::new(fixture.last_position()))
        }
    );
    assert_eq!(
        fixture.state.permissions().grants(&writer()),
        Some(&BTreeSet::new())
    );

    let writer = fixture.open(WRITER, BootId::mint());
    assert_eq!(
        fixture.acquire(writer, [Claim::exclusive(&archive)]).reply,
        not_permitted("example.archive.writer", NameMode::Exclusive)
    );
    assert!(fixture.state.inspect(&archive).is_none());
}

#[test]
fn the_permissions_change_only_from_the_position_the_caller_read() {
    let ids = TestIds::regression();
    let mut fixture = DirectoryFixture::configured(&ids);
    let archive = name("example.archive.writer");
    let trading = name("example.trading");
    let at = |fixture: &DirectoryFixture| Revision::new(fixture.last_position());

    // The first change is made from the position before any.
    let first = permit(&mut fixture, &[exclusive("example.archive.writer")]);
    let first_at = at(&fixture);
    assert_eq!(
        first.reply,
        CommandReply::PermissionsSet {
            revision: Some(first_at)
        }
    );
    assert_eq!(first.effects, vec![Effect::PermissionsChanged]);
    let archive_grant = exclusive("example.archive.writer");
    assert_eq!(
        fixture.state.permissions().grants(&writer()),
        Some(&only(&archive_grant))
    );

    // Sent again after its reply was lost: it changes nothing, and is answered with the
    // permissions as they are.
    let again = permit(&mut fixture, std::slice::from_ref(&archive_grant));
    assert_eq!(
        again.reply,
        CommandReply::PermissionsSet {
            revision: Some(first_at)
        }
    );
    assert!(again.effects.is_empty());

    // Another change from the position before any, as one that arrives late does: it
    // would overwrite the first, so it is refused and told where the permissions are.
    let late = fixture.apply(Command::SetClaimPermissions {
        principal: writer(),
        expected: None,
        grants: vec![exclusive("example.trading")],
    });
    assert_eq!(
        late.reply,
        CommandReply::Rejected(Rejection::StalePermissions {
            current: Some(first_at)
        })
    );
    assert!(late.effects.is_empty());
    assert_eq!(
        fixture.state.permissions().grants(&writer()),
        Some(&only(&archive_grant))
    );

    // From the position it read, a change is made.
    let second = permit(&mut fixture, &[exclusive("example.trading")]);
    let second_at = at(&fixture);
    assert_ne!(second_at, first_at);
    assert_eq!(
        second.reply,
        CommandReply::PermissionsSet {
            revision: Some(second_at)
        }
    );
    let granted_trading = exclusive("example.trading");
    assert_eq!(
        fixture.state.permissions().grants(&writer()),
        Some(&only(&granted_trading))
    );

    // A claim follows the permissions as they now are.
    let writer = fixture.open(WRITER, BootId::mint());
    assert_eq!(
        fixture.acquire(writer, [Claim::exclusive(&archive)]).reply,
        not_permitted("example.archive.writer", NameMode::Exclusive)
    );
    assert!(granted(
        &fixture.acquire(writer, [Claim::exclusive(&trading)]).reply
    ));
}

#[test]
fn the_permissions_say_nothing_of_the_names_a_session_holds() {
    let ids = TestIds::regression();
    let mut fixture = DirectoryFixture::configured(&ids);
    let archive = name("example.archive.writer");
    let pool = name("example.workers");

    // The writer holds a name from before the permissions named it.
    let holder = fixture.open(WRITER, BootId::mint());
    let held = fixture.acquire(holder, [Claim::exclusive(&archive)]);
    let CommandReply::Granted { grants } = held.reply else {
        panic!("the claim is granted before the permissions change");
    };
    permit(&mut fixture, &[Claim::exclusive(&pool)]);

    // The session keeps its name: it confirms the set it holds, and commands it as before.
    assert_eq!(
        fixture.acquire(holder, [Claim::exclusive(&archive)]).reply,
        CommandReply::Granted { grants }
    );
    assert_eq!(
        fixture.command(holder, SessionCommand::Drain).reply,
        CommandReply::Drained
    );
    assert_eq!(fixture.state.inspect(&archive).unwrap().members.len(), 1);

    // A new session of the principal cannot claim it any more.
    let next = fixture.open(WRITER, BootId::mint());
    assert_eq!(
        fixture.acquire(next, [Claim::exclusive(&archive)]).reply,
        not_permitted("example.archive.writer", NameMode::Exclusive)
    );
}

#[test]
fn a_list_that_names_one_name_twice_is_no_set_of_grants() {
    let ids = TestIds::regression();
    let mut fixture = DirectoryFixture::configured(&ids);
    let archive = name("example.archive.writer");
    let twice = CommandReply::Rejected(Rejection::InvalidRequest {
        reason: InvalidRequest::DuplicateName {
            name: archive.clone(),
        },
    });

    // A name cannot be granted in two modes, nor given twice.
    let modes = permit(
        &mut fixture,
        &[Claim::exclusive(&archive), Claim::group_member(&archive)],
    );
    assert_eq!(modes.reply, twice);
    assert!(modes.effects.is_empty());
    let same = permit(
        &mut fixture,
        &[Claim::exclusive(&archive), Claim::exclusive(&archive)],
    );
    assert_eq!(same.reply, twice);
    assert!(same.effects.is_empty());

    // Nothing was made: the permissions are as they were.
    assert_eq!(fixture.state.permissions().revision(), None);
    assert_eq!(fixture.state.permissions().grants(&writer()), None);
}
