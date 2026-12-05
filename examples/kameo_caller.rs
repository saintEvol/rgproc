//! The caller process of the Kameo example.
//!
//! It looks the name up once, resolves the actor behind the directory target, connects
//! to its peer and asks it. Every run does one thing and prints one line: a
//! [`Report`], which names the process start it comes from.
//!
//! ```text
//! cargo run --features server,kameo-remote --example kameo_caller -- --config caller.toml --call hello
//! ```

// Each process uses the part of the shared modules that it needs.
#[allow(dead_code, unused_imports)]
mod kameo_contract;
#[allow(dead_code, unused_imports)]
mod kameo_example;

use kameo_contract as contract;
use kameo_example as example;

use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;

use clap::Parser;
use libp2p::PeerId;
use libp2p::identity::Keypair;
use rgproc::endpoint::EndpointSlot;
use rgproc::id::BootId;
use rgproc::id::EndpointId;
use rgproc::id::Target;
use rgproc::kameo_remote::KameoBridge;
use rgproc::kameo_remote::SignedMessage;
use rgproc::resource::GrantFence;
use uuid::Uuid;

use contract::Afterward;
use contract::CallOutcome;
use contract::ControlAction;
use contract::ControlRequest;
use contract::Operation;
use contract::OtherActor;
use contract::ProcessStart;
use contract::Report;
use contract::ServiceActor;
use contract::ServiceManager;
use contract::ServiceQuery;
use contract::ServiceQueryReply;
use contract::ServiceRequest;

#[derive(Parser)]
struct Opt {
    /// The configuration of the process.
    #[arg(long)]
    config: PathBuf,
    /// Call the service with this text.
    #[arg(long)]
    call: Option<String>,
    /// Call the service with an operation that records the call and then waits this
    /// many milliseconds before replying.
    #[arg(long)]
    record_then_wait: Option<u64>,
    /// How long to wait for a reply. One that arrives later is lost for the caller.
    #[arg(long, default_value_t = 5_000)]
    reply_timeout_ms: u64,
    /// How long one request may take on the wire, on this side of it. A reply that
    /// takes longer is lost for the caller, however long `--reply-timeout-ms`
    /// agreed to wait.
    #[arg(long, default_value_t = 10_000)]
    request_timeout_ms: u64,
    /// Name this activation instead of the one the lookup returned.
    #[arg(long)]
    target: Option<EndpointId>,
    /// Ask the service whether the call with this id finished. Without a call, only
    /// that is asked.
    #[arg(long)]
    query: Option<Uuid>,
    /// Ask the manager of the service to replace the gateway.
    #[arg(long)]
    replace_gateway: bool,
    /// Ask the manager of the service to crash the gateway.
    #[arg(long)]
    crash_gateway: bool,
    /// Report the exit of this activation to the manager, as a late notification does.
    #[arg(long)]
    report_exit: Option<EndpointId>,
    /// Resolve the slot as another actor type, to show the mismatch.
    #[arg(long)]
    other_type: bool,
    /// Connect to a trusted peer at this address, which nobody listens on.
    #[arg(long)]
    dead_address: Option<String>,
}

#[tokio::main]
async fn main() -> ExitCode {
    let opt = Opt::parse();
    example::log();
    let config = match example::ExampleConfig::load(&opt.config) {
        Ok(config) => config,
        Err(error) => return finish(failed(None, "setup", error)),
    };
    let directory = match example::connect(&config) {
        Ok(directory) => directory,
        Err(error) => return finish(failed(None, "setup", error)),
    };
    let swarm =
        match example::start_swarm(&config, Duration::from_millis(opt.request_timeout_ms)).await {
            Ok(swarm) => swarm,
            Err(error) => return finish(failed(None, "setup", error)),
        };
    // Every start of this process is a new one, with its own boot id.
    let process = ProcessStart {
        peer: swarm.peer_id().to_string(),
        boot: BootId::mint(),
    };
    let bridge = KameoBridge::new(swarm.clone());

    // A peer that cannot be reached is diagnosed on its own, before any call.
    if let Some(address) = opt.dead_address {
        let peer = config.swarm.trusted[0]
            .parse::<PeerId>()
            .expect("a peer id");
        let address = address.parse().expect("a multiaddr");
        return match swarm.ensure_peer(&peer, &[address]).await {
            // Nothing listens there. A connection would contradict the setup.
            Ok(()) => finish(failed(
                Some(process),
                "dial",
                "nobody listens at the address, yet the peer connected",
            )),
            Err(error) => finish(failed(Some(process), "dial", error)),
        };
    }

    // The directory is looked up once. A name without a ready holder is an answer, not
    // an error of the lookup.
    let member = match directory.whereis(&config.resource).await {
        Ok(Some(member)) => member,
        Ok(None) => {
            return finish(failed(
                Some(process),
                "not_ready",
                "the service holds no ready endpoint",
            ));
        }
        Err(error) => return finish(failed(Some(process), "lookup", error)),
    };
    let rpc = EndpointSlot::parse(contract::RPC).expect("the slot name is valid");

    // The slot has to hold the actor type the caller asks for.
    if opt.other_type {
        return match bridge.resolve::<OtherActor>(&member, &rpc) {
            Ok(_) => finish(failed(
                Some(process),
                "actor_type_mismatch",
                "the slot resolved to another actor type",
            )),
            Err(error) => finish(failed(Some(process), "actor_type_mismatch", error)),
        };
    }

    let control = EndpointSlot::parse(contract::CONTROL).expect("the slot name is valid");
    let (manager, gateway) = match (
        bridge.resolve::<ServiceManager>(&member, &control),
        bridge.resolve::<ServiceActor>(&member, &rpc),
    ) {
        (Ok(manager), Ok(gateway)) => (manager, gateway),
        (_, Err(error)) => return finish(failed(Some(process), "resolve", error)),
        (Err(error), Ok(_)) => return finish(failed(Some(process), "resolve", error)),
    };
    // Connect to the peer, or reuse the connection that exists. The name is not
    // arbitrated a second time: the call goes straight to the actor.
    if let Err(error) = swarm.ensure_peer(&gateway.peer, &gateway.addresses).await {
        return finish(failed(Some(process), "dial", error));
    }
    let key = match std::fs::read(&config.swarm.key) {
        Ok(bytes) => match Keypair::from_protobuf_encoding(&bytes) {
            Ok(key) if key.public().to_peer_id() == swarm.peer_id() => key,
            _ => return finish(failed(Some(process), "setup", "the swarm key changed")),
        },
        Err(error) => return finish(failed(Some(process), "setup", error)),
    };

    let action = if opt.replace_gateway {
        Some(ControlAction::ReplaceGateway)
    } else if opt.crash_gateway {
        Some(ControlAction::CrashGateway)
    } else {
        opt.report_exit
            .map(|endpoint| ControlAction::ReportExit { endpoint })
    };
    if let Some(action) = action {
        let request = ControlRequest {
            action,
            target: manager.target,
            fence: member.fence.clone(),
        };
        let request = match SignedMessage::sign(&key, ControlRequest::CONTRACT, &request) {
            Ok(request) => request,
            Err(error) => return finish(failed(Some(process), "control", error)),
        };
        return match manager.actor.ask(&request).send().await {
            Ok(reply) => finish(Report::Controlled {
                caller: process,
                reply,
            }),
            Err(error) => finish(failed(Some(process), "control", error)),
        };
    }

    let target = match opt.target {
        Some(endpoint) => Target::new(member.boot, endpoint),
        None => gateway.target,
    };
    let operation = match (&opt.call, opt.record_then_wait) {
        (Some(text), _) => Operation::Echo(text.clone()),
        (None, Some(millis)) => Operation::RecordThenWait { millis },
        // Without an operation there is nothing to call for. Only a query remains.
        (None, None) => {
            return match opt.query {
                Some(request_id) => match asked(&gateway, &key, &member.fence, request_id).await {
                    Ok(reply) => finish(Report::Queried {
                        caller: process,
                        reply,
                    }),
                    Err(error) => finish(failed(Some(process), "query", error)),
                },
                None => finish(failed(
                    Some(process),
                    "usage",
                    "give --call, --record-then-wait or --query",
                )),
            };
        }
    };

    let request_id = opt.query.unwrap_or_else(Uuid::new_v4);
    let message = ServiceRequest {
        target,
        request_id,
        fence: member.fence.clone(),
        operation,
    };
    let message = match SignedMessage::sign(&key, ServiceRequest::CONTRACT, &message) {
        Ok(message) => message,
        Err(error) => return finish(failed(Some(process), "call", error)),
    };
    let sent = gateway
        .actor
        .ask(&message)
        .reply_timeout(Duration::from_millis(opt.reply_timeout_ms))
        .send()
        .await;
    let (reply, lost) = match sent {
        Ok(reply) => (Some(reply), None),
        // The call was sent. Whether it ran is what the request id answers.
        Err(error) => (None, Some(error.to_string())),
    };
    let outcome = CallOutcome {
        request_id,
        reply,
        lost,
        afterwards: match asked(&gateway, &key, &member.fence, request_id).await {
            Ok(reply) => Afterward::Answered(reply),
            Err(error) => Afterward::NotAsked(error),
        },
    };
    finish(Report::Called {
        caller: process,
        outcome,
    })
}

/// Ask the service what became of a call, and why it could not be asked.
async fn asked(
    gateway: &rgproc::kameo_remote::ResolvedRoute<ServiceActor>,
    key: &Keypair,
    fence: &GrantFence,
    request_id: Uuid,
) -> Result<ServiceQueryReply, String> {
    let query = SignedMessage::sign(
        key,
        ServiceQuery::CONTRACT,
        &ServiceQuery {
            request_id,
            target: gateway.target,
            fence: fence.clone(),
        },
    )
    .map_err(|error| error.to_string())?;
    gateway
        .actor
        .ask(&query)
        .send()
        .await
        .map_err(|error| error.to_string())
}

/// The report of a run that failed in `step`.
fn failed(caller: Option<ProcessStart>, step: &str, error: impl std::fmt::Display) -> Report {
    let error = contract::Failure {
        kind: step.to_owned(),
        message: error.to_string(),
    };
    Report::Failed { caller, error }
}

/// Print how the run ended, and end with the status that belongs to it.
fn finish(report: Report) -> ExitCode {
    example::print(&report);
    if matches!(report, Report::Failed { .. }) {
        ExitCode::FAILURE
    } else {
        ExitCode::SUCCESS
    }
}
