use std::path::PathBuf;

use clap::Subcommand;

#[derive(Subcommand)]
pub(crate) enum Command {
    /// Serve a voter on the volume it already has, or on a new, empty one
    Serve {
        /// The voter configuration: node id, cluster identity, data directory, both
        /// listeners, the TLS material and the trusted certificates.
        #[arg(long)]
        config: PathBuf,
    },
    /// Hand the identity, the lease policy and the initial voters to one empty node
    Bootstrap {
        /// The bootstrap configuration: the cluster to form, the node to talk to, the
        /// initial voters, and the TLS material of the management client.
        #[arg(long)]
        config: PathBuf,
    },
    /// Add a voter as a learner, and wait until it caught up with the leader
    AddLearner {
        /// A bootstrap configuration: it names the cluster, the node to talk to and the
        /// TLS material of the management client.
        #[arg(long)]
        config: PathBuf,
        #[arg(long)]
        node_id: u64,
        /// The inner-network listener of the voter, as host:port.
        #[arg(long)]
        raft_addr: String,
        /// The client listener of the voter, as host:port.
        #[arg(long)]
        client_addr: String,
    },
    /// Replace the voters; a voter that is not a member yet has to be a learner
    ChangeVoters {
        /// A bootstrap configuration: it names the cluster, the node to talk to and the
        /// TLS material of the management client.
        #[arg(long)]
        config: PathBuf,
        /// The voters the cluster is left with: `--voters 1 2 3`, or `--voters 1,2,3`.
        #[arg(long, num_args = 1.., value_delimiter = ',')]
        voters: Vec<u64>,
    },
}
