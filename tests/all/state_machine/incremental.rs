use crate::support::{DirectoryFixture, TestIds, changed_names, name};
use rgproc::id::{BootId, Principal};
use rgproc::resource::{Claim, Hold};
use rgproc::server::state_machine::{
    Command, CommandReply, InvalidRequest, MAX_CLAIMS, Publication, Rejection, SessionCommand,
};

fn add(key: &str) -> SessionCommand {
    SessionCommand::ClaimOne {
        claim: Claim::exclusive(&name(key)),
    }
}
fn granted(reply: CommandReply) -> Hold {
    let CommandReply::Claimed { hold } = reply else {
        panic!("expected grant, got {reply:?}")
    };
    hold
}

#[test]
fn changing_one_name_preserves_other_endpoints_and_fences_out_delayed_releases() {
    let mut f = DirectoryFixture::configured(&TestIds::regression());
    let a = f.open("one", BootId::mint());
    let b = f.open("two", BootId::mint());
    let first = granted(f.command(a, add("cart.first")).reply);
    let ready = SessionCommand::Ready {
        publications: vec![Publication {
            hold: first.clone(),
            endpoints: vec![],
        }],
    };
    assert_eq!(f.command(a, ready).reply, CommandReply::Ready);
    let original = f.state.inspect(&first.name).unwrap().members;
    let seq = f.next_seq(a);
    let second = granted(f.sequence(a, seq, add("cart.second")).reply);
    let retry = f.sequence(a, seq, add("cart.second"));
    assert_eq!(granted(retry.reply), second);
    assert!(retry.effects.is_empty());
    assert_eq!(granted(f.command(a, add("cart.first")).reply), first);
    assert!(matches!(
        f.command(b, add("cart.second")).reply,
        CommandReply::Rejected(Rejection::NameInUse { .. })
    ));
    let release = SessionCommand::ReleaseOne {
        hold: second.clone(),
    };
    assert!(matches!(
        f.command(b, release.clone()).reply,
        CommandReply::Rejected(Rejection::NotHeld { .. })
    ));
    let seq = f.next_seq(a);
    let applied = f.sequence(a, seq, release.clone());
    assert_eq!(applied.reply, CommandReply::Released);
    assert_eq!(changed_names(&applied), vec![second.name.clone()]);
    let replay = f.sequence(a, seq, release.clone());
    assert!(replay.effects.is_empty());
    assert_eq!(replay.reply, CommandReply::Released);
    let next = granted(f.command(a, add("cart.second")).reply);
    assert!(next.fence.index() > second.fence.index());
    assert!(matches!(
        f.command(a, release).reply,
        CommandReply::Rejected(Rejection::StaleFence { .. })
    ));
    assert_eq!(f.state.inspect(&first.name).unwrap().members, original);
    assert_eq!(
        f.state.inspect(&next.name).unwrap().members[0].fence,
        next.fence
    );
    f.command(a, SessionCommand::Drain);
    assert_eq!(
        f.command(a, add("cart.third")).reply,
        CommandReply::Rejected(Rejection::Draining)
    );
    assert_eq!(
        f.command(a, SessionCommand::ReleaseOne { hold: next })
            .reply,
        CommandReply::Released
    );
}

#[test]
fn individual_claims_respect_permissions_shared_members_and_the_total_limit() {
    let mut f = DirectoryFixture::configured(&TestIds::regression());
    let a = f.open("one", BootId::mint());
    let b = f.open("two", BootId::mint());
    let group = Claim::group_member(&name("cart.members"));
    f.apply(Command::SetClaimPermissions {
        principal: Principal::parse("one").unwrap(),
        expected: None,
        grants: vec![group.clone()],
    });
    assert!(matches!(
        f.command(a, add("cart.first")).reply,
        CommandReply::Rejected(Rejection::ClaimNotPermitted { .. })
    ));
    let membership = SessionCommand::ClaimOne {
        claim: group.clone(),
    };
    let left = granted(f.command(a, membership.clone()).reply);
    let right = granted(f.command(b, membership).reply);
    f.command(a, SessionCommand::ReleaseOne { hold: left });
    assert_eq!(
        f.state.inspect(&group.name).unwrap().members[0].fence,
        right.fence
    );
    for i in 1..MAX_CLAIMS {
        granted(f.command(b, add(&format!("cart.shard.{i}"))).reply);
    }
    assert_eq!(
        f.command(b, add("cart.full")).reply,
        CommandReply::Rejected(Rejection::InvalidRequest {
            reason: InvalidRequest::BatchTooLarge
        })
    );
    f.command(b, SessionCommand::ReleaseOne { hold: right });
    granted(f.command(b, add("cart.full")).reply);
}
