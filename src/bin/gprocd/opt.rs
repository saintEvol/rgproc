use clap::Parser;

use super::command::Command;

#[derive(Parser)]
#[command(
    name = "gprocd",
    version,
    about = "Deploy a directory voter of GPROC, or form a cluster"
)]
pub(crate) struct Opt {
    #[command(subcommand)]
    pub(crate) command: Command,
}
