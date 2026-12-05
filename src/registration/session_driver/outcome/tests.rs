//! The tests of what comes of the item that was in flight, and of the turns of the
//! driver around it. The helpers are here; the tests are in `drains`, `unknown` and
//! `turns`, and in `closing`, which needs the node of the test.

use std::time::Duration;

use tokio::sync::mpsc;
use tokio::sync::oneshot;
use tokio::time::Instant;

use crate::client::ClientError;
use crate::client::DirectoryClient;
use crate::client::ExchangeOutcome;
use crate::client::OpenedSession;
use crate::holder::BootKey;
use crate::id::BootId;
use crate::id::CommandSeq;
use crate::id::SessionId;
use crate::protocol::Refusal;
use crate::protocol::UnavailableReason;
use crate::registration::command_receipt::CommandReceipt;
use crate::registration::drain_intents::DrainIntents;
use crate::registration::drains::Drains;
use crate::registration::driver_request::DriverRequest;
use crate::registration::gate::Gate;
use crate::registration::gate_state::GateState;
use crate::registration::inflight::Inflight;
use crate::registration::lease_clock::LeaseClock;
use crate::registration::pending_command::PendingCommand;
use crate::registration::queued::Queued;
use crate::registration::session_driver::SessionDriver;
use crate::registration::session_end::SessionEnd;
use crate::registration::session_shared::SessionShared;
use crate::registration::waiter::Waiter;
use crate::server::state_machine::CommandReply;
use crate::server::state_machine::LeasePolicy;
use crate::server::state_machine::Rejection;
use crate::server::state_machine::SessionCommand;

mod drains;
// The node of the test needs tokio-rustls, which only the `server` and `cache`
// features bring in.
#[cfg(all(test, any(feature = "server", feature = "cache")))]
mod closing;
mod turns;
mod unknown;

type Heard = oneshot::Receiver<Result<CommandReceipt, ClientError>>;

/// A driver of the session `client` serves, taking `incoming`, that reaches what
/// `client` reaches. The drains the holder asks for are the ones the driver keeps.
fn driver_over(
    client: DirectoryClient,
    incoming: mpsc::Receiver<DriverRequest>,
    asked: &DrainIntents,
) -> SessionDriver {
    let window = Duration::from_secs(60);
    let session = SessionId::from_log_position(client.cluster(), 1);
    let deadline = LeaseClock.now().deadline_after(window);
    SessionDriver::new(
        client,
        OpenedSession {
            session,
            boot: BootId::mint(),
            lease: LeasePolicy::new(window).expect("a window of sixty seconds"),
            key: BootKey::generate(),
        },
        incoming,
        deadline,
        CommandSeq::FIRST.next(),
        SessionShared {
            gate: Gate::open_until(deadline),
            drains: Drains::new(asked.clone()),
            end: SessionEnd::default(),
        },
    )
}

/// A driver of a session that reaches nobody, with `body` in flight under the
/// first number and its caller waiting, held by nobody.
fn driver_of(body: SessionCommand, asked: &DrainIntents) -> (SessionDriver, Heard) {
    let (requests, incoming) = mpsc::channel(4);
    drop(requests);
    let mut driver = driver_over(DirectoryClient::reaching_nobody(), incoming, asked);
    let heard = in_flight(&mut driver, CommandSeq::FIRST, body);
    (driver, heard)
}

/// Put `body` in flight of `driver` under `seq`, and return where its caller
/// waits.
fn in_flight(driver: &mut SessionDriver, seq: CommandSeq, body: SessionCommand) -> Heard {
    let (reply, heard) = oneshot::channel();
    driver.inflight = Some(Inflight::Command(PendingCommand::new(
        seq,
        body,
        Waiter::impatient(reply),
    )));
    heard
}

/// What the caller heard, if anything.
fn told(heard: &mut Heard) -> Option<Result<CommandReceipt, ClientError>> {
    heard.try_recv().ok()
}

fn no_node_took() -> ExchangeOutcome<CommandReply> {
    ExchangeOutcome::Unresolved {
        submitted: false,
        reason: UnavailableReason::Unreachable,
    }
}

fn refused(rejection: Rejection) -> ExchangeOutcome<CommandReply> {
    ExchangeOutcome::Answered {
        revision: None,
        value: CommandReply::Rejected(rejection),
    }
}

/// A drain the directory refuses for good, as one it can: the numbers of the
/// session do not follow. `Draining` is the refusal of a command that adds
/// routing, never of a drain.
fn gap_in_the_numbers() -> ExchangeOutcome<CommandReply> {
    refused(Rejection::SequenceGap {
        seq: CommandSeq::FIRST,
        expected: CommandSeq::FIRST.next(),
    })
}

/// A node refused the request before anything entered its log.
fn refused_before_the_log() -> ExchangeOutcome<CommandReply> {
    ExchangeOutcome::Refused {
        reason: Refusal::Malformed,
    }
}

fn draining(driver: &SessionDriver) -> bool {
    driver.gate.state() == GateState::Draining
}

fn suspend() -> SessionCommand {
    SessionCommand::Suspend { holds: Vec::new() }
}

fn send(body: SessionCommand, waiter: Waiter) -> DriverRequest {
    DriverRequest::Send { body, waiter }
}

/// The same, waiting in the queue of the driver already.
fn queued(body: SessionCommand, waiter: Waiter) -> Queued {
    Queued::Fresh { body, waiter }
}

fn ready(waiter: Waiter) -> PendingCommand {
    PendingCommand::new(
        CommandSeq::FIRST,
        SessionCommand::Ready {
            publications: Vec::new(),
        },
        waiter,
    )
}

/// A driver over a channel of requests the test holds open, as a holder would, and
/// no renew due for a minute: the tests here end long before.
fn held_driver(
    client: DirectoryClient,
    asked: &DrainIntents,
) -> (SessionDriver, mpsc::Sender<DriverRequest>) {
    let (requests, incoming) = mpsc::channel(4);
    let mut driver = driver_over(client, incoming, asked);
    driver.next_renew_at = Instant::now() + Duration::from_secs(60);
    (driver, requests)
}
