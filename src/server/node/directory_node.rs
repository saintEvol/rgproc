//! The embeddable directory node: its volumes, its Raft instance and its two listeners.

use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use futures::TryFutureExt;
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio_rustls::TlsAcceptor;

use openraft::async_runtime::watch::WatchReceiver;

use crate::server::client_api::ApiContext;
use crate::server::client_api::ClientApi;
use crate::server::network::RaftNetworkFactory;
use crate::server::network::RaftServer;
use crate::server::node::NodeConfig;
use crate::server::node::NodeError;
use crate::server::node::PrincipalTable;
use crate::server::node::lease_supervisor;
use crate::server::node::raft_config;
use crate::server::raft_types::Raft;
use crate::server::storage::DirectoryStateMachine;
use crate::server::storage::FaultPlan;
use crate::server::storage::RocksLogStore;
use crate::tls::PinnedTls;
use crate::tls::TlsIdentity;
use crate::tls::TlsTrust;

/// One voter of the directory.
///
/// Opening it restores the volume of the voter and starts Raft. Serving it binds the
/// inner-network listener for the Raft RPC and the listener for clients and management.
/// The directory node can start, recover and serve clients before any Kameo swarm of the
/// application exists.
pub struct DirectoryNode {
    config: NodeConfig,
    raft: Raft,
    /// Where a received checkpoint becomes a new generation.
    state_machine_dir: PathBuf,
    principals: Arc<PrincipalTable>,
    raft_tls: PinnedTls,
    client_tls: PinnedTls,
}

impl DirectoryNode {
    /// Open the volume of this voter under `config.data_dir` and start Raft.
    ///
    /// A node that finds the state of another cluster on its volume refuses to start:
    /// two cluster histories never meet in one directory.
    pub async fn open(config: NodeConfig) -> Result<Self, NodeError> {
        // A client listener that trusts nobody could never serve a request. That is a
        // deployment mistake, and it fails here rather than at the first request.
        if config.principals.is_empty() {
            return Err(NodeError::NoPrincipals);
        }
        // A node that trusts no voter could take no Raft RPC from a peer, and send
        // none: it could be no more than a cluster of one.
        if config.trusted_voters.is_empty() {
            return Err(NodeError::NoTrustedVoters);
        }
        std::fs::create_dir_all(&config.data_dir)?;

        let log_dir = config.data_dir.join("log");
        let state_machine_dir = config.data_dir.join("sm");
        let fault = Arc::new(FaultPlan::armed(
            config.faults.iter().cloned(),
            config.data_dir.join("faults"),
        ));
        let log = RocksLogStore::open(&log_dir, Arc::clone(&fault)).map_err(|error| {
            NodeError::Storage {
                path: log_dir.clone(),
                error,
            }
        })?;
        let state_machine =
            DirectoryStateMachine::open(&state_machine_dir, config.cluster_id, fault).map_err(
                |error| NodeError::Storage {
                    path: state_machine_dir.clone(),
                    error,
                },
            )?;

        let identity = TlsIdentity::from_pem(
            &read_pem(&config.tls.certificate)?,
            &read_pem(&config.tls.private_key)?,
        )?;
        // The inner-network channel trusts the voters; the client listener trusts the
        // principals. Both present the certificate of this node.
        let raft_tls = PinnedTls::new(
            identity,
            TlsTrust::of(config.trusted_voters.iter().copied()),
        );
        let principals = Arc::new(PrincipalTable::new(config.principals.iter().cloned())?);
        let client_tls = raft_tls.trusting(principals.trust());

        // How long the node waits for a snapshot to arrive bounds every wait on another
        // voter that has no end of its own.
        let idle = Duration::from_millis(config.raft.install_snapshot_timeout_ms);
        let raft = Raft::new(
            config.node_id,
            raft_config::build(&config)?,
            RaftNetworkFactory::new(&raft_tls, idle)?,
            log,
            state_machine,
        )
        .await
        .map_err(|error| NodeError::Raft(error.to_string()))?;
        lease_supervisor::spawn(raft.clone());

        Ok(Self {
            config,
            raft,
            state_machine_dir,
            principals,
            raft_tls,
            client_tls,
        })
    }

    /// Serve both listeners until `shutdown` turns to `true`.
    ///
    /// A Raft node that stops ends the serving with an error: a voter without its Raft
    /// node does not arbitrate.
    pub async fn serve(&self, shutdown: watch::Receiver<bool>) -> Result<(), NodeError> {
        let raft_listener = TcpListener::bind(&self.config.raft_listen).await?;
        let client_listener = TcpListener::bind(&self.config.client_listen).await?;
        tracing::info!(
            node = %self.config.node_id,
            cluster = %self.config.cluster_id,
            raft = %self.config.raft_listen,
            client = %self.config.client_listen,
            "the directory node is listening"
        );

        let idle = Duration::from_millis(self.config.raft.install_snapshot_timeout_ms);
        let raft_server = RaftServer::new(self.raft.clone(), self.state_machine_dir.clone(), idle);
        let client_api = ClientApi::new(
            ApiContext {
                raft: self.raft.clone(),
                cluster: self.config.cluster_id,
                lookups: Default::default(),
            },
            Arc::clone(&self.principals),
        );
        let (stop, stopped) = watch::channel(false);

        // The first of the three that ends decides: the others are dropped with it.
        tokio::try_join!(
            RaftServer::serve(
                &raft_server,
                raft_listener,
                TlsAcceptor::from(Arc::new(self.raft_tls.server_config()?)),
                stopped.clone(),
            )
            .map_err(NodeError::from),
            ClientApi::serve(
                &client_api,
                client_listener,
                TlsAcceptor::from(Arc::new(self.client_tls.server_config()?)),
                stopped.clone(),
            )
            .map_err(NodeError::from),
            self.arbitrate(shutdown, stop),
        )
        .map(|((), (), ())| ())
    }

    /// Stop the Raft node of this voter.
    pub async fn shutdown(&self) {
        if let Err(error) = self.raft.try_shutdown().await {
            tracing::warn!(%error, "the Raft node did not shut down cleanly");
        }
    }

    /// Keep the node arbitrating while Raft runs: report a Raft node that stopped, and
    /// stop the listeners when the caller asks for it or when Raft stopped.
    async fn arbitrate(
        &self,
        mut shutdown: watch::Receiver<bool>,
        stop: watch::Sender<bool>,
    ) -> Result<(), NodeError> {
        let this_voter = self.config.node_id;
        let mut metrics = self.raft.metrics();
        let mut was_leader = None;
        loop {
            tokio::select! {
                changed = shutdown.changed() => {
                    match changed {
                        // The caller asks to stop, or went away without asking: stop either way.
                        Ok(()) if !*shutdown.borrow_and_update() => {}
                        _ => {
                            let _ = stop.send_replace(true);
                            return Ok(());
                        }
                    }
                }
                changed = metrics.changed() => {
                    // The metrics end only with the task that drives Raft, with whatever
                    // it last said. One that ends without saying the node stopped, as
                    // after a panic, stopped it all the same: waiting on would only
                    // come back to this at once, for good.
                    if changed.is_err() {
                        let _ = stop.send_replace(true);
                        return Err(NodeError::Stopped(
                            "the task that drives Raft ended without a word".into(),
                        ));
                    }
                    let metrics = metrics.borrow_and_update().clone();
                    if let Err(fatal) = metrics.running_state {
                        let _ = stop.send_replace(true);
                        return Err(NodeError::Stopped(fatal.to_string()));
                    }
                    let is_leader = metrics.current_leader.as_ref() == Some(&this_voter);
                    if is_leader != was_leader.unwrap_or(false) {
                        tracing::info!(node = %this_voter, is_leader, "the leadership of this voter changed");
                        was_leader = Some(is_leader);
                    }
                }
            }
        }
    }
}

impl Drop for DirectoryNode {
    fn drop(&mut self) {
        // A node that is let go without a shutdown stops its Raft node all the same.
        // The task that watches the leases holds a handle of the node, and would keep
        // it, its storage and itself alive for good.
        match tokio::runtime::Handle::try_current() {
            Ok(runtime) => {
                let raft = self.raft.clone();
                runtime.spawn(async move {
                    let _ = raft.shutdown().await;
                });
            }
            Err(_) => tracing::warn!(
                "a directory node is let go outside a runtime: its Raft node is not stopped by this"
            ),
        }
    }
}

/// Read a PEM file as text.
fn read_pem(path: &Path) -> Result<String, NodeError> {
    Ok(std::fs::read_to_string(path)?)
}
