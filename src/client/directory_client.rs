//! The entry of a business process or a management tool: it speaks to directory nodes
//! over authenticated HTTPS, follows leader hints and checks the cluster of every reply.

use std::sync::Arc;
use std::time::Duration;

use reqwest::Client as HttpClient;
use tokio::time::Instant;

use crate::client::AdminClient;
use crate::client::ClientError;
use crate::client::ClientTimings;
use crate::client::ConnectError;
use crate::client::ExchangeOutcome;
use crate::client::LookupView;
use crate::client::OpenedSession;
use crate::client::SharedTransport;
use crate::client::exchange::exchange;
use crate::client::lookup_error::LookupError;
use crate::client::seeds::seeds_of;
use crate::client::transport::Transport;
use crate::client::watch::Watch;
use crate::holder::BootKey;
use crate::id::BootId;
use crate::id::ClusterId;
use crate::protocol::GroupReply;
use crate::protocol::InspectReply;
use crate::protocol::InspectRequest;
use crate::protocol::LookupRequest;
use crate::protocol::NodeStatus;
use crate::protocol::OpenRequest;
use crate::protocol::PATH_COMMANDS;
use crate::protocol::PATH_INSPECT;
use crate::protocol::PATH_MEMBERS;
use crate::protocol::PATH_SESSIONS;
use crate::protocol::PATH_STATUS;
use crate::protocol::PATH_WHEREIS;
use crate::protocol::Refusal;
use crate::protocol::SessionRequest;
use crate::registration::LeaseClock;
use crate::registration::Registration;
use crate::registration::RegistrationPermit;
use crate::resource::Claim;
use crate::resource::ResourceName;
use crate::server::state_machine::CommandReply;
use crate::server::state_machine::Located;
use crate::tls::PinnedTls;

/// Reaches one arbitration cluster.
#[derive(Clone, Debug)]
pub struct DirectoryClient {
    transport: SharedTransport,
}

impl DirectoryClient {
    /// Reach `cluster` through any of `seeds`, the client listeners of directory nodes
    /// as `host:port`.
    ///
    /// Nothing is sent yet: the first request connects. `tls` holds the identity this
    /// client presents and the certificates of the nodes it trusts.
    pub fn connect(
        cluster: ClusterId,
        seeds: impl IntoIterator<Item = impl Into<String>>,
        tls: PinnedTls,
    ) -> Result<Self, ConnectError> {
        Self::connect_with_timings(cluster, seeds, tls, ClientTimings::default())
    }

    /// Same as [`DirectoryClient::connect`], with explicit timeouts.
    pub fn connect_with_timings(
        cluster: ClusterId,
        seeds: impl IntoIterator<Item = impl Into<String>>,
        tls: PinnedTls,
        timings: ClientTimings,
    ) -> Result<Self, ConnectError> {
        let seeds = seeds_of(seeds)?;
        if tls.trust().is_empty() {
            return Err(ConnectError::NoTrustedCertificates);
        }

        let config = tls.client_config()?;
        let http = HttpClient::builder()
            .use_preconfigured_tls(config)
            // A connection that is not made in time is given up on as one that
            // failed: nothing was sent, which is what the caller has to know. The
            // time is less than that of the attempt, so that this timer, and not the
            // one of the request, runs out first: see `ClientTimings::connect_timeout`.
            .connect_timeout(timings.connect_timeout())
            .no_proxy()
            // A node answers itself. Where a redirect would lead is no node of this
            // cluster by any proof, so none is followed.
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|error| ConnectError::HttpClient(error.to_string()))?;
        Ok(Self {
            transport: Arc::new(Transport::new(http, cluster, seeds, timings)),
        })
    }

    /// A client that reaches no node and opens no connection, for a test of a module
    /// that gives an item an exchange: its one seed is no address, so nothing is sent
    /// and no proxy is asked.
    #[cfg(test)]
    pub(crate) fn reaching_nobody() -> Self {
        let http = HttpClient::builder()
            .no_proxy()
            .build()
            .expect("a client that asks no proxy is built");
        Self {
            transport: Arc::new(Transport::new(
                http,
                ClusterId::mint(),
                vec!["nobody".to_owned()],
                ClientTimings::default(),
            )),
        }
    }

    /// A client over `transport`, for a test that has a node of its own to reach.
    #[cfg(all(test, any(feature = "server", feature = "cache")))]
    pub(crate) fn over(transport: crate::client::SharedTransport) -> Self {
        Self { transport }
    }

    /// The cluster this client fixed. A node of another cluster is never used.
    pub fn cluster(&self) -> ClusterId {
        self.transport.cluster
    }

    /// How long one logical request keeps trying.
    pub(crate) fn operation_timeout(&self) -> Duration {
        self.transport.timings.operation_timeout
    }

    /// The pause the session driver keeps between two attempts of one item.
    pub(crate) fn retry_pause(&self) -> Duration {
        self.transport.timings.retry_pause
    }

    /// Open a session for `boot`, claim `claims` for it in one command, and drive the
    /// session from there.
    ///
    /// The session is bound to a signing key that exists in this process alone, one per
    /// process start and cluster, minted before the `Open` is first sent. Every command
    /// and renew the driver sends carries a proof made with it, and
    /// [`Registration::prove_activation`] answers a challenge of a resource with it.
    /// [`Registration::holder_key`] is its public half, which a lookup of a held name
    /// returns.
    ///
    /// The first grant is valid locally only while the admission window, three fifths
    /// of the window of the lease, counts from the moment the `Open` is first sent,
    /// taken just before the send.
    ///
    /// [`ClientError::Unavailable`] is also what comes back when a node may have taken
    /// the `Open` and none can be asked again: the reason then is what a node of the
    /// cluster last said of it, or else why the last connection failed, or else that
    /// no answer arrived before the deadline, and it says nothing of whether the
    /// `Open` was taken. Nothing is lost by it: a repeated `Open` returns the session
    /// that is already open and observes it anew, as a renew does, so the session is
    /// watched for a whole window from the moment the directory applied the `Open` of
    /// this call, which is after its send; and an open session holds no name.
    ///
    /// One process start has at most one driver per cluster, including across client
    /// instances. A second call returns [`ClientError::RegistrationInUse`] while that
    /// driver is running or closing. Clone the registration to share it.
    ///
    /// A call given up while the names are being acquired leaves its session to the
    /// lease of the directory or to the next registration of the same start. Made
    /// again under that start and for the same claims, the next one is answered with
    /// what the first `AcquireAll` got, or, where the directory never applied it, with
    /// what a first claim on that session gets. For other claims it is refused, as
    /// reusing the number of the claim the session keeps, where that was applied; such
    /// a session lives until a whole window passes with no registration under that
    /// start, so other claims want a new start.
    ///
    /// A registration the directory refused ([`ClientError::Rejected`], for no fault of
    /// the numbers) has its session closed as well as the driver can, and the start is
    /// free to register again once that close is applied. Until then a retry under
    /// that start is answered with the same refusal, for other claims refused as
    /// reusing the number, and, should the close land under it, told the session is
    /// gone ([`ClientError::Lost`] with
    /// [`Revoked`](crate::client::LostReason::Revoked)). One given up while it was
    /// being made closes nothing, nor does one refused for a fault of the numbers.
    pub async fn register(
        &self,
        boot: BootId,
        claims: impl IntoIterator<Item = Claim>,
    ) -> Result<Registration, ClientError> {
        let permit = RegistrationPermit::acquire(self.cluster(), boot)?;
        let key = BootKey::for_start(self.cluster(), boot);
        let first_sent = LeaseClock.now();
        let opened = self.open_session(boot, &key).await?;
        Registration::acquire(
            self.clone(),
            opened,
            first_sent,
            claims.into_iter().collect(),
            permit,
        )
        .await
    }

    /// Open one session with initial claims, then change individual names
    /// without replacing the session. A group membership is a useful first
    /// claim for a pool of workers. Releasing the last name keeps the session.
    pub async fn register_dynamic(
        &self,
        boot: BootId,
        claims: impl IntoIterator<Item = Claim>,
    ) -> Result<crate::registration::DynamicRegistration, ClientError> {
        self.register(boot, claims)
            .await
            .map(crate::registration::DynamicRegistration::new)
    }

    /// The ready holder of an exclusive name.
    ///
    /// `Ok(None)` is a successful empty result: the name is absent, or its holder is not
    /// ready. A name of another mode is the error [`LookupError::WrongMode`], and a
    /// cluster that cannot confirm the answer is [`LookupError::Unavailable`].
    /// Use [`Self::whereis_with_revision`] to retain the revision of an empty answer.
    pub async fn whereis(&self, name: &ResourceName) -> Result<Option<Located>, LookupError> {
        Ok(self.whereis_with_revision(name).await?.value)
    }

    /// The authoritative holder and applied revision, including for an empty result.
    pub async fn whereis_with_revision(
        &self,
        name: &ResourceName,
    ) -> Result<LookupView<Option<Located>>, LookupError> {
        let request = LookupRequest {
            cluster: self.cluster(),
            name: name.clone(),
        };
        lookup_view(Arc::clone(&self.transport), PATH_WHEREIS, &request).await
    }

    /// Every ready member of a group, possibly none.
    /// Use [`Self::members_with_revision`] to retain the revision of an empty answer.
    pub async fn members(&self, name: &ResourceName) -> Result<Vec<Located>, LookupError> {
        Ok(self.members_with_revision(name).await?.value)
    }

    /// The authoritative group membership and applied revision, including for an
    /// empty group.
    pub async fn members_with_revision(
        &self,
        name: &ResourceName,
    ) -> Result<LookupView<Vec<Located>>, LookupError> {
        let request = LookupRequest {
            cluster: self.cluster(),
            name: name.clone(),
        };
        let reply: LookupView<GroupReply> =
            lookup_view(Arc::clone(&self.transport), PATH_MEMBERS, &request).await?;
        Ok(reply.map(|group| group.members))
    }

    /// Every name with every holder and its phase.
    ///
    /// A node that cannot confirm a quorum answers with its last observation, marked
    /// [`Authority::Stale`](crate::protocol::Authority::Stale).
    pub async fn inspect(&self) -> Result<InspectReply, LookupError> {
        self.inspect_names(None).await
    }

    /// One name with every holder and its phase.
    pub async fn inspect_name(&self, name: &ResourceName) -> Result<InspectReply, LookupError> {
        self.inspect_names(Some(name.clone())).await
    }

    /// Watch one name. The stream starts with a snapshot and continues with a snapshot
    /// after each change.
    pub fn watch(&self, name: &ResourceName) -> Watch {
        Watch::new(Arc::clone(&self.transport), name.clone())
    }

    /// What one node reports about itself: its leader, whether it leads, and what it
    /// applied. The node is the one the client would send the next request to.
    pub async fn status(&self) -> Result<NodeStatus, LookupError> {
        lookup(Arc::clone(&self.transport), PATH_STATUS, &()).await
    }

    /// Management requests for the cluster.
    pub fn admin(&self) -> AdminClient {
        AdminClient::new(Arc::clone(&self.transport))
    }

    async fn inspect_names(&self, name: Option<ResourceName>) -> Result<InspectReply, LookupError> {
        let request = InspectRequest {
            cluster: self.cluster(),
            name,
        };
        lookup(Arc::clone(&self.transport), PATH_INSPECT, &request).await
    }

    /// Open a session for the authenticated principal and `boot`, bound to the public
    /// half of `key`.
    ///
    /// A repeated `Open` returns the session that is already open and observes it
    /// anew, as a renew does, so an attempt whose reply was lost is simply sent again.
    /// The session keeps the key it was bound by: an `Open` that offers another one is
    /// refused ([`Rejection::HolderMismatch`]), so a start sends none but its own.
    ///
    /// [`Rejection::HolderMismatch`]: crate::server::state_machine::Rejection::HolderMismatch
    pub(crate) async fn open_session(
        &self,
        boot: BootId,
        key: &BootKey,
    ) -> Result<OpenedSession, ClientError> {
        let public = key.public();
        let request = OpenRequest {
            cluster: self.cluster(),
            boot,
            holder: public,
        };
        let outcome: ExchangeOutcome<CommandReply> =
            exchange(&self.transport, PATH_SESSIONS, &request).await;
        match outcome {
            ExchangeOutcome::Answered {
                value:
                    CommandReply::Opened {
                        session,
                        lease,
                        holder,
                    },
                ..
            } => {
                // A node that opened the session without binding the key leaves it a
                // session nothing can prove itself with. That is not the session this
                // process asked for, and it is said here rather than found at a resource.
                if holder != Some(public) {
                    return Err(ClientError::Protocol(
                        "the node opened the session without binding the holder key".into(),
                    ));
                }
                Ok(OpenedSession {
                    session,
                    boot,
                    lease,
                    key: key.clone(),
                })
            }
            ExchangeOutcome::Answered {
                value: CommandReply::Rejected(rejection),
                ..
            } => Err(ClientError::Rejected(rejection)),
            ExchangeOutcome::Answered { .. } => Err(ClientError::Protocol(
                "the node answered an Open with another reply".into(),
            )),
            ExchangeOutcome::Refused { reason } => Err(ClientError::Refused(reason)),
            // Repeating an Open is harmless, so an attempt that may have reached a node
            // is not reported as one whose outcome is unknown.
            ExchangeOutcome::Unresolved { reason, .. } => Err(ClientError::Unavailable(reason)),
            ExchangeOutcome::ClusterMismatch { served } => Err(ClientError::ClusterMismatch {
                expected: self.cluster(),
                served,
            }),
        }
    }

    /// Send one request of an open session before `deadline`.
    pub(crate) async fn session_exchange(
        &self,
        request: &SessionRequest,
        deadline: Instant,
    ) -> ExchangeOutcome<CommandReply> {
        crate::client::exchange::exchange_command_until(
            &self.transport,
            PATH_COMMANDS,
            request,
            deadline,
        )
        .await
    }
}

/// Turn the outcome of a lookup into its three results.
async fn lookup<T: serde::de::DeserializeOwned>(
    transport: SharedTransport,
    path: &str,
    request: &impl serde::Serialize,
) -> Result<T, LookupError> {
    Ok(lookup_view(transport, path, request).await?.value)
}

async fn lookup_view<T: serde::de::DeserializeOwned>(
    transport: SharedTransport,
    path: &str,
    request: &impl serde::Serialize,
) -> Result<LookupView<T>, LookupError> {
    match exchange(&transport, path, request).await {
        ExchangeOutcome::Answered { revision, value } => Ok(LookupView {
            cluster: transport.cluster,
            revision,
            value,
        }),
        ExchangeOutcome::Refused {
            reason: Refusal::ModeMismatch(mismatch),
        } => Err(LookupError::WrongMode(mismatch)),
        ExchangeOutcome::Refused {
            reason: Refusal::ClusterMismatch { served },
        } => Err(LookupError::ClusterMismatch {
            expected: transport.cluster,
            served,
        }),
        ExchangeOutcome::Refused { reason } => Err(LookupError::Protocol(format!("{reason:?}"))),
        ExchangeOutcome::Unresolved { reason, .. } => Err(LookupError::Unavailable(reason)),
        ExchangeOutcome::ClusterMismatch { served } => Err(LookupError::ClusterMismatch {
            expected: transport.cluster,
            served,
        }),
    }
}
