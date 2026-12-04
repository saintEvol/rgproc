//! One voter of a test cluster: how to reach it, where it keeps its state, and how it
//! runs.

use std::path::Path;
use std::path::PathBuf;
use std::process::Command;
use std::sync::Arc;

use rgproc::id::NodeId;
use rgproc::protocol::VoterEndpoint;
use rgproc::server::node::DirectoryNode;
use rgproc::server::node::NodeConfig;
use tokio::sync::watch;

use crate::support::running::Running;

/// One voter of the cluster.
pub(crate) struct Voter {
    pub(crate) id: NodeId,
    pub(crate) config: NodeConfig,
    pub(crate) running: Option<Running>,
}

impl Voter {
    pub(crate) fn client_addr(&self) -> &str {
        &self.config.client_listen
    }

    /// The address the Raft listener of the voter is reached at.
    pub(crate) fn raft_addr(&self) -> &str {
        &self.config.raft_listen
    }

    pub(crate) fn data_dir(&self) -> &Path {
        &self.config.data_dir
    }

    /// The voter as the initial voter configuration names it.
    pub(crate) fn endpoint(&self) -> VoterEndpoint {
        VoterEndpoint {
            node_id: self.id,
            raft_addr: self.config.raft_listen.clone(),
            client_addr: self.config.client_listen.clone(),
        }
    }

    pub(crate) fn is_running(&self) -> bool {
        self.running.is_some()
    }

    /// Take what runs the voter, leaving it not running.
    pub(crate) fn running_take(&mut self) -> Option<Running> {
        self.running.take()
    }

    /// Take the process of this voter once it ended on its own, with how it ended.
    pub(crate) fn collect_exited(&mut self) -> Option<std::process::ExitStatus> {
        let exited = match &mut self.running {
            Some(Running::Process { child }) => child.try_wait().ok().flatten(),
            _ => None,
        };
        if exited.is_some() {
            self.running = None;
        }
        exited
    }

    pub(crate) fn is_embedded(&self) -> bool {
        matches!(self.running, Some(Running::Embedded { .. }))
    }

    /// Start the voter embedded in the test process.
    ///
    /// Its configuration is written as the file a deployment would write, and read back
    /// from there, so that an embedded voter starts exactly like a `gprocd` process.
    pub(crate) async fn start_embedded(&mut self, config_file: PathBuf) {
        let text = toml::to_string(&self.config).expect("the configuration is TOML");
        std::fs::write(&config_file, text).expect("the configuration is written");
        let config = NodeConfig::load(&config_file).expect("the configuration reads back");
        let node = Arc::new(
            DirectoryNode::open(config)
                .await
                .unwrap_or_else(|error| panic!("voter {} does not open: {error}", self.id)),
        );
        let (stop, stopped) = watch::channel(false);
        let served = {
            let node = Arc::clone(&node);
            tokio::spawn(async move {
                if let Err(error) = node.serve(stopped).await {
                    tracing::debug!(%error, "an embedded voter stopped serving");
                }
            })
        };
        self.running = Some(Running::Embedded { node, stop, served });
    }

    /// Start the voter as a `gprocd serve` process.
    ///
    /// The process logs warnings, or what `RGPROC_TEST_NODE_LOG` asks for.
    pub(crate) fn start_process(&mut self, config_file: PathBuf) {
        // The same file a deployment writes: nothing is passed to the process in memory.
        let text = toml::to_string(&self.config).expect("the configuration is TOML");
        std::fs::write(&config_file, text).expect("the configuration is written");
        let child = Command::new(env!("CARGO_BIN_EXE_gprocd"))
            .args(["serve", "--config"])
            .arg(&config_file)
            .env(
                "RUST_LOG",
                std::env::var("RGPROC_TEST_NODE_LOG").unwrap_or_else(|_| "warn".into()),
            )
            .spawn()
            .expect("`gprocd` starts");
        self.running = Some(Running::Process { child });
    }

    /// Stop the voter as a shutdown does: it flushes and closes what it has.
    pub(crate) async fn stop(&mut self) {
        match self.running.take() {
            Some(Running::Embedded { node, stop, served }) => {
                let _ = stop.send_replace(true);
                node.shutdown().await;
                let _ = served.await;
            }
            Some(Running::Process { mut child }) => {
                super::signal::signal(child.id(), "TERM").await;
                let _ = child.wait();
            }
            None => {}
        }
    }

    /// Stop the voter without letting it finish anything, as a crash or a power loss does.
    ///
    /// Only a voter that runs as a process can crash: an embedded one would need to be
    /// torn down from inside its own process.
    pub(crate) fn crash(&mut self) {
        match self.running.take() {
            Some(Running::Process { mut child }) => {
                let _ = child.kill();
                let _ = child.wait();
            }
            Some(running) => {
                self.running = Some(running);
                panic!(
                    "voter {} does not run as a process and cannot crash",
                    self.id
                );
            }
            None => {}
        }
    }
}

/// A voter that goes out of scope while it runs takes its process with it.
///
/// A test that fails must not leave a `gprocd` behind: it would hold the output pipes
/// the test runner waits on.
impl Drop for Voter {
    fn drop(&mut self) {
        if let Some(Running::Process { child }) = &mut self.running {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}
