//! `AcquireAll`: creation, group coexistence, mode conflicts and all-or-nothing grants.

use rgproc::id::BootId;
use rgproc::resource::Claim;
use rgproc::resource::GrantFence;
use rgproc::resource::Hold;
use rgproc::resource::NameMode;
use rgproc::server::state_machine::CommandReply;
use rgproc::server::state_machine::Effect;
use rgproc::server::state_machine::InvalidRequest;
use rgproc::server::state_machine::MAX_CLAIMS;
use rgproc::server::state_machine::MemberPhase;
use rgproc::server::state_machine::Rejection;

use crate::support::DirectoryFixture;
use crate::support::TestIds;
use crate::support::changed_names;
use crate::support::name;

#[test]
fn the_first_claim_of_an_absent_name_creates_it_with_the_grant_at_that_position() {
    let ids = TestIds::regression();
    let mut fixture = DirectoryFixture::configured(&ids);
    let archive = name("example.archive.writer");
    let writer = fixture.open("writer-a", BootId::mint());

    let acquired = fixture.acquire(writer, [Claim::exclusive(&archive)]);
    let granted_at = fixture.last_position();

    assert_eq!(
        acquired.reply,
        CommandReply::Granted {
            grants: vec![Hold::new(
                archive.clone(),
                GrantFence::new(ids.cluster, archive.clone(), granted_at)
            )]
        }
    );
    assert_eq!(
        acquired.effects,
        vec![
            Effect::SessionChanged { session: writer },
            Effect::NameChanged {
                name: archive.clone()
            }
        ]
    );

    // The name exists in the mode of its first claim, and its holder is not routable yet.
    let view = fixture
        .state
        .inspect(&archive)
        .expect("the name was created");
    assert_eq!(view.mode, NameMode::Exclusive);
    assert_eq!(view.members.len(), 1);
    assert_eq!(view.members[0].phase, MemberPhase::Starting);
    assert_eq!(view.members[0].session, writer);
    assert_eq!(fixture.state.lookup_exclusive(&archive), Ok(None));
}

#[test]
fn a_second_claimant_of_an_exclusive_name_is_refused_and_holds_nothing() {
    let ids = TestIds::regression();
    let mut fixture = DirectoryFixture::configured(&ids);
    let archive = name("example.archive.writer");
    let writer = fixture.open("writer-a", BootId::mint());
    fixture.acquire(writer, [Claim::exclusive(&archive)]);
    let contender = fixture.open("writer-b", BootId::mint());

    let refused = fixture.acquire(contender, [Claim::exclusive(&archive)]);

    assert_eq!(
        refused.reply,
        CommandReply::Rejected(Rejection::NameInUse {
            name: archive.clone(),
            holder: writer
        })
    );
    assert!(changed_names(&refused).is_empty());
    let view = fixture.state.inspect(&archive).unwrap();
    assert_eq!(view.members.len(), 1);
    assert_eq!(view.members[0].session, writer);
}

#[test]
fn group_members_coexist_and_each_claims_once_per_session() {
    let ids = TestIds::regression();
    let mut fixture = DirectoryFixture::configured(&ids);
    let workers = name("example.workers");
    let first = fixture.open("worker-a", BootId::mint());
    let second = fixture.open("worker-b", BootId::mint());

    let first_grant = fixture.acquire(first, [Claim::group_member(&workers)]);
    let second_grant = fixture.acquire(second, [Claim::group_member(&workers)]);

    assert!(matches!(first_grant.reply, CommandReply::Granted { .. }));
    assert!(matches!(second_grant.reply, CommandReply::Granted { .. }));
    let view = fixture.state.inspect(&workers).unwrap();
    assert_eq!(view.mode, NameMode::Group);
    assert_eq!(view.members.len(), 2);

    // The mode of the group is fixed: an exclusive claim on it is a mode conflict.
    let third = fixture.open("worker-c", BootId::mint());
    let conflict = fixture.acquire(third, [Claim::exclusive(&workers)]);
    assert_eq!(
        conflict.reply,
        CommandReply::Rejected(Rejection::NameModeConflict {
            name: workers.clone(),
            existing: NameMode::Group,
            requested: NameMode::Exclusive
        })
    );
    assert_eq!(fixture.state.inspect(&workers).unwrap().members.len(), 2);
}

#[test]
fn a_batch_fails_whole_when_one_name_is_taken() {
    let ids = TestIds::regression();
    let mut fixture = DirectoryFixture::configured(&ids);
    let taken = name("example.taken");
    let fresh = name("example.fresh");
    let holder = fixture.open("holder", BootId::mint());
    fixture.acquire(holder, [Claim::exclusive(&taken)]);
    let contender = fixture.open("contender", BootId::mint());

    let refused = fixture.acquire(
        contender,
        [Claim::exclusive(&fresh), Claim::exclusive(&taken)],
    );

    assert_eq!(
        refused.reply,
        CommandReply::Rejected(Rejection::NameInUse {
            name: taken.clone(),
            holder
        })
    );
    // Zero new resources: the fresh name was not created and the contender holds none.
    assert!(changed_names(&refused).is_empty());
    assert!(fixture.state.inspect(&fresh).is_none());
    assert_holds_nothing(&fixture, contender);
}

/// No name counts `session` among its members.
fn assert_holds_nothing(fixture: &DirectoryFixture, session: rgproc::id::SessionId) {
    let held: Vec<_> = fixture
        .state
        .view()
        .names
        .into_iter()
        .filter(|record| {
            record
                .members
                .iter()
                .any(|member| member.session == session)
        })
        .collect();
    assert!(held.is_empty(), "{session} still holds {held:?}");
}

#[test]
fn a_malformed_batch_is_refused_without_creating_anything() {
    let ids = TestIds::regression();
    let mut fixture = DirectoryFixture::configured(&ids);
    let resource = name("example.resource");
    let session = fixture.open("worker", BootId::mint());

    let empty = fixture.acquire(session, []);
    assert_eq!(
        empty.reply,
        CommandReply::Rejected(Rejection::InvalidRequest {
            reason: InvalidRequest::EmptyBatch
        })
    );

    let duplicated = fixture.acquire(
        session,
        [Claim::exclusive(&resource), Claim::exclusive(&resource)],
    );
    assert_eq!(
        duplicated.reply,
        CommandReply::Rejected(Rejection::InvalidRequest {
            reason: InvalidRequest::DuplicateName {
                name: resource.clone()
            }
        })
    );
    assert!(fixture.state.inspect(&resource).is_none());
}

#[test]
fn a_session_confirms_its_fixed_claim_set_and_cannot_change_it() {
    let ids = TestIds::regression();
    let mut fixture = DirectoryFixture::configured(&ids);
    let archive = name("example.archive.writer");
    let session = fixture.open("writer-a", BootId::mint());
    let first = fixture.acquire(session, [Claim::exclusive(&archive)]);
    let CommandReply::Granted { grants } = first.reply else {
        panic!("the first claim is granted");
    };

    // The same set again returns the existing fences.
    let again = fixture.acquire(session, [Claim::exclusive(&archive)]);
    assert_eq!(
        again.reply,
        CommandReply::Granted {
            grants: grants.clone()
        }
    );
    // A confirmation under a new sequence number records that number, and changes no name.
    assert!(changed_names(&again).is_empty());

    // Another set needs another session.
    let other = name("example.other");
    let changed = fixture.acquire(
        session,
        [Claim::exclusive(&archive), Claim::exclusive(&other)],
    );
    assert_eq!(
        changed.reply,
        CommandReply::Rejected(Rejection::ClaimSetFixed)
    );
    assert!(fixture.state.inspect(&other).is_none());
}

#[test]
fn one_command_grants_several_names_under_fences_that_share_its_position() {
    let ids = TestIds::regression();
    let mut fixture = DirectoryFixture::configured(&ids);
    let writer = name("example.archive.writer");
    let index = name("example.archive.index");
    let session = fixture.open("writer-a", BootId::mint());

    let acquired = fixture.acquire(
        session,
        [Claim::exclusive(&writer), Claim::exclusive(&index)],
    );
    let granted_at = fixture.last_position();

    let CommandReply::Granted { grants } = acquired.reply else {
        panic!("the claims are granted");
    };
    assert_eq!(grants.len(), 2);
    assert!(grants.iter().all(|hold| hold.fence.index == granted_at));
    assert_eq!(grants[0].fence.cluster, ids.cluster);
}

#[test]
fn after_a_release_the_next_grant_has_a_larger_fence_index() {
    let ids = TestIds::regression();
    let mut fixture = DirectoryFixture::configured(&ids);
    let archive = name("example.archive.writer");
    let first = fixture.open("writer-a", BootId::mint());
    let CommandReply::Granted { grants } =
        fixture.acquire(first, [Claim::exclusive(&archive)]).reply
    else {
        panic!("the first claim is granted");
    };
    let first_fence = grants[0].fence.clone();

    let closed = fixture.command(first, rgproc::server::state_machine::SessionCommand::Close);
    assert_eq!(closed.reply, CommandReply::Closed);
    assert!(fixture.state.inspect(&archive).is_none());

    let second = fixture.open("writer-b", BootId::mint());
    let CommandReply::Granted { grants } =
        fixture.acquire(second, [Claim::exclusive(&archive)]).reply
    else {
        panic!("the second claim is granted");
    };
    assert!(grants[0].fence.index > first_fence.index);
}

#[test]
fn a_batch_of_more_names_than_one_acquire_all_may_hold_is_refused_whole() {
    let ids = TestIds::regression();
    let mut fixture = DirectoryFixture::configured(&ids);
    let holder = fixture.open("writer-a", BootId::mint());

    // As many names as one `AcquireAll` may hold are granted together, under fences
    // that share one position.
    let most: Vec<Claim> = (0..MAX_CLAIMS)
        .map(|at| Claim::exclusive(&name(&format!("example.resource.{at}"))))
        .collect();
    let granted_at = fixture.last_position() + 1;
    let CommandReply::Granted { grants } = fixture.acquire(holder, most.clone()).reply else {
        panic!("as many names as one batch may hold are granted");
    };
    assert_eq!(grants.len(), MAX_CLAIMS);
    assert!(grants.iter().all(|hold| hold.fence.index == granted_at));

    // One name more is refused as a whole, before any name is looked at: the one that
    // was added exists no more than the others change.
    let one_more = name("example.resource.one-more");
    let mut too_many = most;
    too_many.push(Claim::exclusive(&one_more));
    let refused = fixture.acquire(holder, too_many);
    assert_eq!(
        refused.reply,
        CommandReply::Rejected(Rejection::InvalidRequest {
            reason: InvalidRequest::BatchTooLarge
        })
    );
    assert!(fixture.state.inspect(&one_more).is_none());
}
