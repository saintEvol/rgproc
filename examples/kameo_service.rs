//! The service process of the Kameo example.
//!
//! It holds one exclusive name, and publishes one actor behind it. A manager owns the
//! gateway actor and is the only one that publishes and withdraws its endpoints. Every
//! event of the manager is printed as one JSON line.
//!
//! ```text
//! cargo run --features server,kameo-remote --example kameo_service -- --config service.toml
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

use clap::Parser;
use kameo::actor::Spawn;
use rgproc::endpoint::EndpointSlot;
use rgproc::id::BootId;
use rgproc::kameo_remote::KameoBridge;
use rgproc::resource::Claim;

use contract::ManagerArgs;
use contract::ServiceManager;
use contract::Serving;

#[derive(Parser)]
struct Opt {
    /// The configuration of the process.
    #[arg(long)]
    config: PathBuf,
}

#[tokio::main]
async fn main() -> ExitCode {
    let opt = Opt::parse();
    example::log();
    let config = match example::ExampleConfig::load(&opt.config) {
        Ok(config) => config,
        Err(error) => return example::failed(error),
    };
    let caller_peer = match config.caller_peer.parse::<libp2p::PeerId>() {
        Ok(peer) => peer,
        Err(error) => return example::failed(error),
    };
    let directory = match example::connect(&config) {
        Ok(directory) => directory,
        Err(error) => return example::failed(error),
    };
    // The Kameo swarm is independent of the directory: it starts on its own.
    let swarm = match example::start_swarm(
        &config,
        rgproc::kameo_remote::SwarmConfig::DEFAULT_REQUEST_TIMEOUT,
    )
    .await
    {
        Ok(swarm) => swarm,
        Err(error) => return example::failed(error),
    };

    // The process claims the name with the boot id of this start. A restart is a new
    // start, with a new boot id and a new session.
    let boot = BootId::mint();
    let registration = match directory
        .register(boot, [Claim::exclusive(&config.resource)])
        .await
    {
        Ok(registration) => registration,
        Err(error) => return example::failed(error),
    };
    let grant = match registration.grant(&config.resource) {
        Ok(grant) => grant.clone(),
        Err(error) => return example::failed(error),
    };

    let (events, mut reported) = tokio::sync::mpsc::unbounded_channel();
    let manager = ServiceManager::spawn(ManagerArgs {
        registration: registration.clone(),
        resource: config.resource.clone(),
        slot: EndpointSlot::parse(contract::RPC).expect("the slot name is valid"),
        bridge: KameoBridge::new(swarm.clone()),
        boot,
        grant,
        ownership: registration.ownership(),
        callers: std::collections::BTreeMap::from([(caller_peer, config.caller.clone())]),
        events,
    });

    example::print(&serde_json::json!({
        "serving": Serving {
            peer: swarm.peer_id().to_string(),
            boot,
            resource: config.resource.clone(),
            session: registration.session(),
        }
    }));

    // Report what the manager does until the process is asked to stop.
    let mut terminate =
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(terminate) => terminate,
            Err(error) => return example::failed(error),
        };
    loop {
        tokio::select! {
            event = reported.recv() => match event {
                Some(event) => example::print(&event),
                // The manager is gone: it stopped with its last reference.
                None => break,
            },
            _ = tokio::signal::ctrl_c() => break,
            _ = terminate.recv() => break,
        }
    }
    let _ = manager.stop_gracefully().await;
    // Close the session on the way out: the directory releases the name at once,
    // instead of waiting for the lease to run out.
    let _ = registration.close().await;
    ExitCode::SUCCESS
}
