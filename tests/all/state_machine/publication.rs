//! Publishing endpoints: `Ready`, `Suspend` and `ReplaceEndpoint`, and what a lookup
//! returns for an absent name, a starting holder and a ready one.

use rgproc::endpoint::EndpointAddress;
use rgproc::endpoint::EndpointDescription;
use rgproc::endpoint::EndpointProtocol;
use rgproc::endpoint::EndpointSlot;
use rgproc::endpoint::EndpointSpec;
use rgproc::holder::BootKey;
use rgproc::id::BootId;
use rgproc::id::EndpointId;
use rgproc::id::Principal;
use rgproc::id::Target;
use rgproc::resource::Claim;
use rgproc::resource::GrantFence;
use rgproc::resource::Hold;
use rgproc::resource::ResourceName;
use rgproc::server::state_machine::CommandReply;
use rgproc::server::state_machine::Effect;
use rgproc::server::state_machine::EndpointPublication;
use rgproc::server::state_machine::InvalidRequest;
use rgproc::server::state_machine::Located;
use rgproc::server::state_machine::MemberPhase;
use rgproc::server::state_machine::Publication;
use rgproc::server::state_machine::Rejection;
use rgproc::server::state_machine::SessionCommand;

use crate::support::DirectoryFixture;
use crate::support::TestIds;
use crate::support::changed_names;
use crate::support::name;

const RPC: &str = "rpc";

/// A service the session acquired and holds under `fence`.
struct HeldService {
    name: ResourceName,
    fence: GrantFence,
    boot: BootId,
}

fn acquire_service(fixture: &mut DirectoryFixture, principal: &str) -> HeldService {
    let service = name("example.service");
    let boot = BootId::mint();
    let session = fixture.open(principal, boot);
    let CommandReply::Granted { grants } =
        fixture.acquire(session, [Claim::exclusive(&service)]).reply
    else {
        panic!("the claim is granted");
    };
    HeldService {
        name: service,
        fence: grants[0].fence.clone(),
        boot,
    }
}

fn endpoint(boot: BootId, slot: &str, address: &str) -> EndpointSpec {
    let target = Target::new(boot, EndpointId::mint());
    EndpointSpec::new(
        EndpointSlot::parse(slot).unwrap(),
        target,
        EndpointDescription::new(
            EndpointProtocol::parse("kameo-remote").unwrap(),
            EndpointAddress::parse(address).unwrap(),
        ),
    )
}

fn ready_command(service: &HeldService, endpoints: Vec<EndpointSpec>) -> SessionCommand {
    SessionCommand::Ready {
        publications: vec![Publication {
            hold: Hold::new(service.name.clone(), service.fence.clone()),
            endpoints,
        }],
    }
}

fn replace_command(
    service: &HeldService,
    slot: &str,
    expected: Option<EndpointId>,
    replacement: Option<EndpointSpec>,
) -> SessionCommand {
    SessionCommand::ReplaceEndpoint {
        hold: Hold::new(service.name.clone(), service.fence.clone()),
        slot: EndpointSlot::parse(slot).unwrap(),
        expected,
        replacement,
    }
}

#[test]
fn withdrawing_a_stopped_data_activation_keeps_the_one_that_replaced_it() {
    let ids = TestIds::regression();
    let mut fixture = DirectoryFixture::configured(&ids);
    let service = acquire_service(&mut fixture, "service-a");
    let session = fixture.state.inspect(&service.name).unwrap().members[0].session;
    let hold = || Hold::new(service.name.clone(), service.fence.clone());
    let first = endpoint(service.boot, "data", "first");
    let next = endpoint(service.boot, "data", "next");
    for (endpoint, previous) in [
        (first.clone(), None),
        (next.clone(), Some(first.endpoint_id)),
    ] {
        let published = fixture.command(
            session,
            SessionCommand::PublishEndpoint {
                publications: vec![EndpointPublication {
                    hold: hold(),
                    previous,
                }],
                endpoint,
            },
        );
        assert_eq!(published.reply, CommandReply::EndpointPublished);
    }
    let late = fixture.command(
        session,
        SessionCommand::WithdrawEndpoint {
            holds: vec![hold()],
            slot: first.slot,
            endpoint: first.endpoint_id,
        },
    );
    assert_eq!(late.reply, CommandReply::EndpointWithdrawn);
    assert!(changed_names(&late).is_empty());
    let ready = fixture
        .state
        .lookup_exclusive(&service.name)
        .unwrap()
        .unwrap();
    assert_eq!(ready.endpoints, vec![next]);
}

#[test]
fn a_pure_resource_becomes_routable_with_no_endpoint_once_ready() {
    let ids = TestIds::regression();
    let mut fixture = DirectoryFixture::configured(&ids);
    let service = acquire_service(&mut fixture, "service-a");
    let session = fixture.state.inspect(&service.name).unwrap().members[0].session;

    // Absent, and present but starting: both are an empty lookup, and inspection tells
    // them apart.
    assert_eq!(
        fixture.state.lookup_exclusive(&name("example.absent")),
        Ok(None)
    );
    assert_eq!(fixture.state.lookup_exclusive(&service.name), Ok(None));
    assert!(fixture.state.inspect(&name("example.absent")).is_none());
    assert_eq!(
        fixture.state.inspect(&service.name).unwrap().members[0].phase,
        MemberPhase::Starting
    );

    let published = fixture.command(session, ready_command(&service, vec![]));
    let revision = rgproc::id::Revision::new(fixture.last_position());

    assert_eq!(published.reply, CommandReply::Ready);
    assert_eq!(
        published.effects,
        vec![
            Effect::SessionChanged { session },
            Effect::NameChanged {
                name: service.name.clone()
            }
        ]
    );
    assert_eq!(
        fixture.state.lookup_exclusive(&service.name),
        Ok(Some(Located {
            revision,
            session,
            boot: service.boot,
            principal: Principal::parse("service-a").unwrap(),
            phase: MemberPhase::Ready,
            holder: fixture.key(session).map(BootKey::public),
            fence: service.fence.clone(),
            endpoints: vec![],
        }))
    );
    // A ready holder of an exclusive name answers a group lookup with a mode error.
    assert!(fixture.state.lookup_group(&service.name).is_err());
}

#[test]
fn one_invalid_publication_refuses_the_whole_batch() {
    let ids = TestIds::regression();
    let mut fixture = DirectoryFixture::configured(&ids);
    let service = acquire_service(&mut fixture, "service-a");
    let session = fixture.state.inspect(&service.name).unwrap().members[0].session;
    let good = Publication {
        hold: Hold::new(service.name.clone(), service.fence.clone()),
        endpoints: vec![],
    };
    // The second name is not held by this session.
    let bad = Publication {
        hold: Hold::new(
            name("example.other"),
            GrantFence::new(ids.cluster, name("example.other"), 1),
        ),
        endpoints: vec![],
    };

    let refused = fixture.command(
        session,
        SessionCommand::Ready {
            publications: vec![good, bad],
        },
    );

    assert_eq!(
        refused.reply,
        CommandReply::Rejected(Rejection::NotHeld {
            name: name("example.other")
        })
    );
    assert!(changed_names(&refused).is_empty());
    assert_eq!(
        fixture.state.inspect(&service.name).unwrap().members[0].phase,
        MemberPhase::Starting
    );
}

#[test]
fn an_endpoint_of_another_process_start_is_refused_with_the_whole_batch() {
    let ids = TestIds::regression();
    let mut fixture = DirectoryFixture::configured(&ids);
    let service = acquire_service(&mut fixture, "service-a");
    let session = fixture.state.inspect(&service.name).unwrap().members[0].session;
    let foreign = endpoint(BootId::mint(), RPC, "/ip4/127.0.0.1/tcp/4001");

    let refused = fixture.command(session, ready_command(&service, vec![foreign]));

    assert_eq!(
        refused.reply,
        CommandReply::Rejected(Rejection::InvalidRequest {
            reason: InvalidRequest::TargetBootMismatch {
                name: service.name.clone()
            }
        })
    );
    assert!(
        fixture.state.inspect(&service.name).unwrap().members[0]
            .endpoints
            .is_empty()
    );
}

#[test]
fn suspend_returns_the_name_to_starting_and_keeps_grant_and_endpoints() {
    let ids = TestIds::regression();
    let mut fixture = DirectoryFixture::configured(&ids);
    let service = acquire_service(&mut fixture, "service-a");
    let session = fixture.state.inspect(&service.name).unwrap().members[0].session;
    let published = endpoint(service.boot, RPC, "/ip4/127.0.0.1/tcp/4001");
    fixture.command(session, ready_command(&service, vec![published.clone()]));

    let suspended = fixture.command(
        session,
        SessionCommand::Suspend {
            holds: vec![Hold::new(service.name.clone(), service.fence.clone())],
        },
    );

    assert_eq!(suspended.reply, CommandReply::Suspended);
    // Routing is withdrawn; the grant and the endpoints stay.
    assert_eq!(fixture.state.lookup_exclusive(&service.name), Ok(None));
    let member = &fixture.state.inspect(&service.name).unwrap().members[0];
    assert_eq!(member.phase, MemberPhase::Starting);
    assert_eq!(member.fence, service.fence);
    assert_eq!(member.endpoints, vec![published.clone()]);

    // A later Ready makes it routable again.
    fixture.command(session, ready_command(&service, vec![published]));
    assert!(
        fixture
            .state
            .lookup_exclusive(&service.name)
            .unwrap()
            .is_some()
    );
}

#[test]
fn an_endpoint_is_added_only_into_an_empty_slot() {
    let ids = TestIds::regression();
    let mut fixture = DirectoryFixture::configured(&ids);
    let service = acquire_service(&mut fixture, "service-a");
    let session = fixture.state.inspect(&service.name).unwrap().members[0].session;
    let first = endpoint(service.boot, RPC, "/ip4/127.0.0.1/tcp/4001");
    let second = endpoint(service.boot, RPC, "/ip4/127.0.0.1/tcp/4002");

    let added = fixture.command(
        session,
        replace_command(&service, RPC, None, Some(first.clone())),
    );
    assert_eq!(
        added.reply,
        CommandReply::EndpointChanged {
            slot: first.slot.clone(),
            endpoint: Some(first.clone())
        }
    );

    // The slot is no longer empty, so adding fails even for the current endpoint's id
    // omitted.
    let again = fixture.command(
        session,
        replace_command(&service, RPC, None, Some(second.clone())),
    );
    assert_eq!(
        again.reply,
        CommandReply::Rejected(Rejection::StaleTarget {
            name: service.name.clone(),
            slot: first.slot.clone()
        })
    );
    assert_eq!(
        fixture.state.inspect(&service.name).unwrap().members[0].endpoints,
        vec![first.clone()]
    );
}

#[test]
fn a_late_exit_report_cannot_withdraw_or_replace_the_newer_activation() {
    let ids = TestIds::regression();
    let mut fixture = DirectoryFixture::configured(&ids);
    let service = acquire_service(&mut fixture, "service-a");
    let session = fixture.state.inspect(&service.name).unwrap().members[0].session;
    let old = endpoint(service.boot, RPC, "/ip4/127.0.0.1/tcp/4001");
    let new = endpoint(service.boot, RPC, "/ip4/127.0.0.1/tcp/4002");
    fixture.command(
        session,
        replace_command(&service, RPC, None, Some(old.clone())),
    );

    // The gateway restarted: the new activation takes the slot from the old one.
    let replaced = fixture.command(
        session,
        replace_command(&service, RPC, Some(old.endpoint_id), Some(new.clone())),
    );
    assert_eq!(
        replaced.reply,
        CommandReply::EndpointChanged {
            slot: new.slot.clone(),
            endpoint: Some(new.clone())
        }
    );

    // The exit notification of the old activation arrives late, twice.
    let late_withdraw = fixture.command(
        session,
        replace_command(&service, RPC, Some(old.endpoint_id), None),
    );
    let stale = CommandReply::Rejected(Rejection::StaleTarget {
        name: service.name.clone(),
        slot: new.slot.clone(),
    });
    assert_eq!(late_withdraw.reply, stale);
    let late_replace = fixture.command(
        session,
        replace_command(
            &service,
            RPC,
            Some(old.endpoint_id),
            Some(endpoint(service.boot, RPC, "/x")),
        ),
    );
    assert_eq!(late_replace.reply, stale);

    let member = &fixture.state.inspect(&service.name).unwrap().members[0];
    assert_eq!(member.endpoints, vec![new.clone()]);
    assert_eq!(member.fence, service.fence);
}

#[test]
fn a_replacement_is_a_new_activation_and_withdraw_names_its_endpoint() {
    let ids = TestIds::regression();
    let mut fixture = DirectoryFixture::configured(&ids);
    let service = acquire_service(&mut fixture, "service-a");
    let session = fixture.state.inspect(&service.name).unwrap().members[0].session;
    let current = endpoint(service.boot, RPC, "/ip4/127.0.0.1/tcp/4001");
    fixture.command(
        session,
        replace_command(&service, RPC, None, Some(current.clone())),
    );

    // Reusing the id keeps the old references reachable: refused.
    let same_id = fixture.command(
        session,
        replace_command(
            &service,
            RPC,
            Some(current.endpoint_id),
            Some(current.clone()),
        ),
    );
    assert_eq!(
        same_id.reply,
        CommandReply::Rejected(Rejection::InvalidRequest {
            reason: InvalidRequest::ReplacementReusesEndpointId {
                name: service.name.clone(),
                slot: current.slot.clone()
            }
        })
    );

    // Withdrawing needs the endpoint id that is in the slot.
    let wrong = fixture.command(
        session,
        replace_command(&service, RPC, Some(EndpointId::mint()), None),
    );
    assert_eq!(
        wrong.reply,
        CommandReply::Rejected(Rejection::StaleTarget {
            name: service.name.clone(),
            slot: current.slot.clone()
        })
    );
    let unnamed = fixture.command(session, replace_command(&service, RPC, None, None));
    assert_eq!(
        unnamed.reply,
        CommandReply::Rejected(Rejection::InvalidRequest {
            reason: InvalidRequest::EmptySlotOperation {
                name: service.name.clone(),
                slot: current.slot.clone()
            }
        })
    );

    let withdrawn = fixture.command(
        session,
        replace_command(&service, RPC, Some(current.endpoint_id), None),
    );
    assert_eq!(
        withdrawn.reply,
        CommandReply::EndpointChanged {
            slot: current.slot.clone(),
            endpoint: None
        }
    );
    assert!(
        fixture.state.inspect(&service.name).unwrap().members[0]
            .endpoints
            .is_empty()
    );
}

#[test]
fn endpoint_change_of_a_name_that_is_not_held_is_refused() {
    let ids = TestIds::regression();
    let mut fixture = DirectoryFixture::configured(&ids);
    let service = acquire_service(&mut fixture, "service-a");
    let other = HeldService {
        name: name("example.other"),
        fence: GrantFence::new(ids.cluster, name("example.other"), 1),
        boot: service.boot,
    };
    let session = fixture.state.inspect(&service.name).unwrap().members[0].session;

    let refused = fixture.command(
        session,
        replace_command(&other, RPC, None, Some(endpoint(service.boot, RPC, "/x"))),
    );

    assert_eq!(
        refused.reply,
        CommandReply::Rejected(Rejection::NotHeld {
            name: other.name.clone()
        })
    );
}
