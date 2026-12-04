//! `gprocd`: deploy a directory voter, or form and change a cluster.
//!
//! The binary only assembles what the library offers. `serve` opens a voter on the
//! volume it already has; `bootstrap` hands the identity, the lease policy and the
//! initial voters to one empty node that is already listening.

mod bootstrap;
mod command;
mod failed;
mod manage;
mod management_client;
mod opt;
mod serve;

use std::process::ExitCode;

use clap::Parser;
use rgproc::id::NodeId;
use rgproc::protocol::VoterEndpoint;

use bootstrap::bootstrap;
use command::Command;
use manage::manage;
use opt::Opt;
use serve::serve;

#[tokio::main]
async fn main() -> ExitCode {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .init();

    match Opt::parse().command {
        Command::Serve { config } => serve(&config).await,
        Command::Bootstrap { config } => bootstrap(&config).await,
        Command::AddLearner {
            config,
            node_id,
            raft_addr,
            client_addr,
        } => {
            let voter = VoterEndpoint {
                node_id: NodeId::new(node_id),
                raft_addr,
                client_addr,
            };
            manage(
                &config,
                |admin| async move { admin.add_learner(voter).await },
            )
            .await
        }
        Command::ChangeVoters { config, voters } => {
            let voters = voters.into_iter().map(NodeId::new).collect::<Vec<_>>();
            manage(
                &config,
                |admin| async move { admin.change_voters(voters).await },
            )
            .await
        }
    }
}
