//! A directory cluster for tests: the identities, the certificates and the configuration
//! of its voters, which then run embedded or as `gprocd` processes.

use std::path::PathBuf;
use std::time::Duration;

use rgproc::client::ClientTimings;
use rgproc::client::DirectoryClient;
use rgproc::id::ClusterId;
use rgproc::id::NodeId;
use rgproc::protocol::NodeStatus;
use rgproc::protocol::VoterEndpoint;
use rgproc::server::node::NodeConfig;
use rgproc::server::node::RaftTimings;
use rgproc::server::node::TlsFiles;
use rgproc::server::state_machine::LeasePolicy;
use rgproc::tls::TlsTrust;

use crate::support::await_condition::await_condition;
use crate::support::free_port::free_port;
use crate::support::mode::Mode;
use crate::support::principals::Principals;
use crate::support::running::Running;
use crate::support::test_identity::TestIdentity;
use crate::support::test_identity::trust;
use crate::support::voter::Voter;
use crate::support::who::Who;

impl Drop for Cluster {
    fn drop(&mut self) {
        // The embedded voters stop with their Raft nodes when the last handle goes.
        // The processes are killed by the voters themselves as they drop.
        for voter in &mut self.voters {
            if voter.is_embedded()
                && let Some(Running::Embedded { stop, node, served }) = voter.running_take()
            {
                let _ = stop.send_replace(true);
                tokio::spawn(async move {
                    node.shutdown().await;
                    let _ = served.await;
                });
            }
        }
    }
}

/// Raft timings that elect and recover quickly on one machine.
pub(crate) fn fast_raft() -> RaftTimings {
    RaftTimings {
        heartbeat_interval_ms: 30,
        election_timeout_min_ms: 150,
        election_timeout_max_ms: 300,
        ..RaftTimings::default()
    }
}

/// A directory cluster.
pub(crate) struct Cluster {
    pub(crate) id: ClusterId,
    /// The lease policy the cluster is formed with.
    pub(crate) lease: LeasePolicy,
    /// The certificates, the configuration files and the volumes of the voters.
    pub(crate) directory: PathBuf,
    pub(crate) voters: Vec<Voter>,
    /// The certificates of the voters, which every client trusts.
    pub(crate) node_trust: TlsTrust,
    /// The PEM text of every voter certificate, in the order of the voters.
    #[cfg_attr(not(feature = "kameo-remote"), allow(dead_code))]
    pub(crate) voter_certificates: Vec<String>,
    principals: Principals,
    mode: Mode,
}

impl Cluster {
    /// Mint the cluster, and write the certificates of `count` voters. No voter runs
    /// yet.
    pub(crate) fn prepare(count: u64, window: Duration, mode: Mode) -> Self {
        Self::prepare_with(count, window, mode, Principals::mint())
    }

    /// Mint another cluster, whose nodes admit the same principals as `alike`: a client
    /// of the one is admitted by a node of the other, which serves another cluster.
    pub(crate) fn prepare_as(count: u64, window: Duration, mode: Mode, alike: &Cluster) -> Self {
        Self::prepare_with(count, window, mode, alike.principals.clone())
    }

    /// Mint the cluster with these `principals`.
    fn prepare_with(count: u64, window: Duration, mode: Mode, principals: Principals) -> Self {
        init_tracing();
        let id = ClusterId::mint();
        let directory = tempfile::tempdir()
            .expect("a directory for the cluster")
            .keep();
        let nodes: Vec<TestIdentity> = (0..count).map(|_| TestIdentity::self_signed()).collect();
        let node_trust = trust(&nodes.iter().collect::<Vec<_>>());

        let voters = nodes
            .iter()
            .enumerate()
            .map(|(index, identity)| {
                let node_id = NodeId::new(index as u64 + 1);
                let certificate = directory.join(format!("voter-{node_id}.crt.pem"));
                let private_key = directory.join(format!("voter-{node_id}.key.pem"));
                std::fs::write(&certificate, &identity.certificate_pem).unwrap();
                std::fs::write(&private_key, &identity.key_pem).unwrap();
                Voter {
                    id: node_id,
                    config: NodeConfig {
                        node_id,
                        cluster_id: id,
                        data_dir: directory.join(format!("voter-{node_id}")),
                        raft_listen: format!("127.0.0.1:{}", free_port()),
                        client_listen: format!("127.0.0.1:{}", free_port()),
                        raft: fast_raft(),
                        tls: TlsFiles {
                            certificate,
                            private_key,
                        },
                        trusted_voters: node_trust.fingerprints().copied().collect(),
                        principals: principals.entries(),
                        faults: Vec::new(),
                    },
                    running: None,
                }
            })
            .collect();
        Self {
            id,
            lease: LeasePolicy::new(window).expect("the window is at least one second"),
            directory,
            voters,
            node_trust,
            voter_certificates: nodes
                .iter()
                .map(|node| node.certificate_pem.clone())
                .collect(),
            principals,
            mode,
        }
    }

    /// Start `count` voters and form the cluster.
    pub(crate) async fn start(count: u64, window: Duration, mode: Mode) -> Self {
        let mut cluster = Self::prepare(count, window, mode);
        cluster.start_every_voter().await;
        cluster.form().await;
        cluster
    }

    /// Write the certificates of every voter into one PEM file, for a process that
    /// trusts the directory through a file.
    pub(crate) fn write_voters_pem(&self) -> PathBuf {
        let path = self.directory.join("voters.pem");
        std::fs::write(&path, self.voter_certificates.concat()).unwrap();
        path
    }

    /// The identities of the principals, to write them or build clients from them.
    pub(crate) fn principals(&self) -> &Principals {
        &self.principals
    }

    /// Start every voter that is not running, in the mode of the cluster.
    pub(crate) async fn start_every_voter(&mut self) {
        for index in 0..self.voters.len() {
            if !self.voters[index].is_running() {
                self.start_at(index).await;
            }
        }
    }

    /// Start one voter that is not running, in the mode of the cluster.
    pub(crate) async fn start_voter(&mut self, voter: u64) {
        let index = voter as usize - 1;
        assert!(
            !self.voters[index].is_running(),
            "voter {} already runs",
            self.voters[index].id
        );
        self.start_at(index).await;
    }

    /// Start the voter at `index`, in the mode of the cluster.
    async fn start_at(&mut self, index: usize) {
        let config_file = self
            .directory
            .join(format!("voter-{}.toml", self.voters[index].id));
        match self.mode {
            Mode::Embedded => self.voters[index].start_embedded(config_file).await,
            Mode::Processes => self.voters[index].start_process(config_file),
        }
    }

    /// Hand the identity, the lease policy and every voter of the cluster to it.
    pub(crate) async fn form(&self) {
        self.form_with(self.endpoints()).await;
    }

    /// Hand the identity, the lease policy and `voters` to the cluster.
    ///
    /// A voter that is left out is no member once the cluster is formed. The call
    /// repeats until a leader that a quorum follows answered, because a voter that just
    /// started may need a moment before it can take the request.
    pub(crate) async fn form_with(&self, voters: Vec<VoterEndpoint>) {
        self.await_listeners().await;
        let admin = self.client(Who::Admin);
        let deadline = std::time::Instant::now() + Duration::from_secs(30);
        loop {
            match admin.admin().bootstrap(self.lease, voters.clone()).await {
                Ok(_) => return,
                Err(error) => {
                    assert!(
                        std::time::Instant::now() < deadline,
                        "the cluster does not form: {error}"
                    );
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            }
        }
    }

    /// Wait until every voter accepts a connection on its client listener.
    pub(crate) async fn await_listeners(&self) {
        let addresses: Vec<String> = self
            .voters
            .iter()
            .filter(|voter| voter.is_running())
            .map(|voter| voter.client_addr().to_owned())
            .collect();
        await_condition("every voter listens", Duration::from_secs(20), || {
            let addresses = addresses.clone();
            async move {
                for address in &addresses {
                    if tokio::net::TcpStream::connect(address).await.is_err() {
                        return false;
                    }
                }
                true
            }
        })
        .await;
    }

    pub(crate) fn voter(&self, voter: u64) -> &Voter {
        &self.voters[voter as usize - 1]
    }

    /// The voters as the initial voter configuration names them.
    pub(crate) fn endpoints(&self) -> Vec<VoterEndpoint> {
        self.voters.iter().map(Voter::endpoint).collect()
    }

    /// Some of the voters, by number, as the initial voter configuration names them.
    pub(crate) fn endpoints_of(&self, voters: &[u64]) -> Vec<VoterEndpoint> {
        voters
            .iter()
            .map(|voter| self.voter(*voter).endpoint())
            .collect()
    }

    /// A client that acts as `who` and reaches the cluster through the voters.
    pub(crate) fn client(&self, who: Who) -> DirectoryClient {
        DirectoryClient::connect(
            self.id,
            self.voters
                .iter()
                .map(|voter| voter.client_addr().to_owned()),
            self.principals.tls(who, &self.node_trust),
        )
        .expect("the client is set up")
    }

    /// A client that acts as `who`, reaches the cluster through `seeds`, and waits as
    /// `timings` says.
    pub(crate) fn client_timed(
        &self,
        who: Who,
        seeds: impl IntoIterator<Item = String>,
        timings: ClientTimings,
    ) -> DirectoryClient {
        DirectoryClient::connect_with_timings(
            self.id,
            seeds,
            self.principals.tls(who, &self.node_trust),
            timings,
        )
        .expect("the client is set up")
    }

    /// A client that acts as `who` that gives up on one request after `operation_timeout`,
    /// however far it got.
    pub(crate) fn client_within(&self, who: Who, operation_timeout: Duration) -> DirectoryClient {
        DirectoryClient::connect_with_timings(
            self.id,
            self.voters
                .iter()
                .map(|voter| voter.client_addr().to_owned()),
            self.principals.tls(who, &self.node_trust),
            ClientTimings {
                operation_timeout,
                ..ClientTimings::default()
            },
        )
        .expect("the client is set up")
    }

    /// A client that acts as `who` and reaches the cluster through `seeds`, in order.
    pub(crate) fn client_with_seeds(
        &self,
        who: Who,
        seeds: impl IntoIterator<Item = String>,
    ) -> DirectoryClient {
        DirectoryClient::connect(self.id, seeds, self.principals.tls(who, &self.node_trust))
            .expect("the client is set up")
    }

    /// A client that acts as `who` and expects the cluster `cluster`. It trusts the
    /// certificates `trust` and reaches them through `seeds`.
    pub(crate) fn client_trusting(
        &self,
        who: Who,
        cluster: ClusterId,
        trust: impl IntoIterator<Item = rgproc::tls::CertFingerprint>,
        seeds: impl IntoIterator<Item = String>,
    ) -> DirectoryClient {
        DirectoryClient::connect(
            cluster,
            seeds,
            self.principals.tls(who, &TlsTrust::of(trust)),
        )
        .expect("the client is set up")
    }

    /// A client that acts as `who`, trusts the voters of this cluster and reaches them
    /// through `seeds`, but was told to expect the cluster `cluster`.
    pub(crate) fn client_expecting(
        &self,
        who: Who,
        cluster: ClusterId,
        seeds: impl IntoIterator<Item = String>,
    ) -> DirectoryClient {
        DirectoryClient::connect(cluster, seeds, self.principals.tls(who, &self.node_trust))
            .expect("the client is set up")
    }

    /// A client that acts as `who` and reaches one voter only.
    pub(crate) fn client_of(&self, who: Who, voter: u64) -> DirectoryClient {
        DirectoryClient::connect(
            self.id,
            [self.voter(voter).client_addr().to_owned()],
            self.principals.tls(who, &self.node_trust),
        )
        .expect("the client is set up")
    }

    /// What one voter reports about itself, or `None` when it does not answer.
    pub(crate) async fn status_of(&self, voter: u64) -> Option<NodeStatus> {
        self.client_of(Who::Observer, voter).status().await.ok()
    }

    /// The voters that report themselves as the leader.
    pub(crate) async fn leaders(&self) -> Vec<NodeId> {
        let mut leaders = Vec::new();
        for voter in &self.voters {
            if let Some(status) = self.status_of(voter.id.get()).await
                && status.is_leader
            {
                leaders.push(voter.id);
            }
        }
        leaders
    }

    /// Wait until exactly one voter leads, and return it.
    pub(crate) async fn await_leader(&self) -> NodeId {
        await_condition("exactly one leader", Duration::from_secs(20), || async {
            self.leaders().await.len() == 1
        })
        .await;
        self.leaders().await.remove(0)
    }

    /// Wait until every running voter applied at least `position`.
    pub(crate) async fn await_applied_everywhere(&self, position: u64) {
        await_condition("every voter applies", Duration::from_secs(20), || async {
            for voter in &self.voters {
                if !voter.is_running() {
                    continue;
                }
                let applied = match self.status_of(voter.id.get()).await {
                    Some(status) => status.applied,
                    None => return false,
                };
                if !applied.is_some_and(|applied| applied.get() >= position) {
                    return false;
                }
            }
            true
        })
        .await;
    }

    /// Stop a voter cleanly.
    pub(crate) async fn stop_voter(&mut self, voter: u64) {
        self.voters[voter as usize - 1].stop().await;
    }

    /// Stop a voter without letting it finish anything.
    pub(crate) fn crash_voter(&mut self, voter: u64) {
        self.voters[voter as usize - 1].crash();
    }
}

/// Show the logs of the library when `RUST_LOG` asks for them.
fn init_tracing() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "rgproc=off".into()),
        )
        .with_test_writer()
        .try_init();
}
