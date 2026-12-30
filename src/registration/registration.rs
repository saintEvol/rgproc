//! The session of one process start, as the application holds it.

use std::sync::Arc;

use tokio::sync::mpsc;
use tokio::sync::oneshot;

use crate::client::ClientError;
use crate::client::DirectoryClient;
use crate::client::OpenedSession;
use crate::endpoint::EndpointSlot;
use crate::endpoint::EndpointSpec;
use crate::holder::ActivationProof;
use crate::holder::HolderChallenge;
use crate::holder::HolderKey;
use crate::id::BootId;
use crate::id::CommandSeq;
use crate::id::EndpointId;
use crate::id::SessionId;
use crate::registration::CommandReceipt;
use crate::registration::DrainIntents;
use crate::registration::Drains;
use crate::registration::NotHeld;
use crate::registration::Ownership;
use crate::registration::RegistrationPermit;
use crate::registration::driver_request::DriverRequest;
use crate::registration::gate::Gate;
use crate::registration::lease_now::LeaseNow;
use crate::registration::pending_command::PendingCommand;
use crate::registration::registration_inner::RegistrationInner;
use crate::registration::session_driver::SessionDriver;
use crate::registration::session_end::SessionEnd;
use crate::registration::session_shared::SessionShared;
use crate::registration::waiter::Waiter;
use crate::resource::Claim;
use crate::resource::GrantFence;
use crate::resource::Hold;
use crate::resource::Offer;
use crate::resource::ResourceName;
use crate::server::state_machine::CommandReply;
#[cfg(feature = "cache")]
use crate::server::state_machine::EndpointPublication;
use crate::server::state_machine::Publication;
use crate::server::state_machine::SessionCommand;

/// How many commands may wait for the driver at once.
const COMMAND_QUEUE: usize = 32;

/// The session of one process start: what it holds, and the only sender of its commands.
///
/// Every clone shares one serial driver. The driver renews the lease, sends the commands
/// in order with one in flight at a time, and keeps the local admission gate that
/// [`Registration::ownership`] exposes.
#[derive(Clone, Debug)]
pub struct Registration {
    inner: Arc<RegistrationInner>,
}

impl Registration {
    /// Acquire `claims` for the session `opened` and start driving it.
    ///
    /// `first_sent` is when the `Open` of the session was first sent: the first grant is
    /// valid locally only while the admission window, three fifths of the window of the
    /// lease, counts from that moment.
    pub(crate) async fn acquire(
        client: DirectoryClient,
        opened: OpenedSession,
        first_sent: LeaseNow,
        claims: Vec<Claim>,
        mut permit: RegistrationPermit,
    ) -> Result<Self, ClientError> {
        let OpenedSession {
            session,
            boot,
            lease,
            key,
        } = opened;
        let deadline = first_sent.deadline_after(lease.admission_window());
        let gate = Gate::open_until(deadline);
        permit.bind(gate.clone());
        let ownership = Ownership::new(gate.clone());
        let drains = DrainIntents::default();
        let end = SessionEnd::default();
        let (requests, incoming) = mpsc::channel(COMMAND_QUEUE);
        let (reply, receipt) = oneshot::channel();
        let acquire = PendingCommand::new(
            CommandSeq::FIRST,
            SessionCommand::AcquireAll { claims },
            Waiter::patient(reply),
        );
        let driver = SessionDriver::new(
            client,
            OpenedSession {
                session,
                boot,
                lease,
                key: key.clone(),
            },
            incoming,
            deadline,
            CommandSeq::FIRST.next(),
            SessionShared {
                gate,
                drains: Drains::new(drains.clone()),
                end: end.clone(),
            },
        );
        tokio::spawn(async move {
            let _permit = permit;
            driver.run(acquire).await;
        });

        // If this wait is abandoned, `requests` is dropped with the future. The driver
        // then sees that nobody holds the registration: the session of one handed over
        // below, or of one refused outright, is closed as well as the driver can, and one refused
        // for a fault of the numbers or abandoned while it was being made closes
        // nothing. The driver ending says why on the gate when it ended on purpose, as
        // when the cluster it reached is another one.
        let receipt = receipt.await.map_err(|_| {
            ownership.loss().map_or_else(
                || {
                    ClientError::Protocol(
                        "the session driver stopped before the names were acquired".into(),
                    )
                },
                ClientError::Lost,
            )
        })?;
        match receipt {
            Ok(CommandReceipt {
                reply: CommandReply::Granted { grants: holds },
                ..
            }) => {
                // Said with nothing to wait for between it and the return: a caller
                // that gave up on the call gave up before this, and its driver, told
                // nothing, closes no session.
                let _ = requests.try_send(DriverRequest::OwnsSession);
                Ok(Self {
                    inner: Arc::new(RegistrationInner {
                        session,
                        boot,
                        key,
                        grants: holds
                            .iter()
                            .map(|hold| (hold.name.clone(), hold.fence.clone()))
                            .collect(),
                        holds,
                        requests,
                        ownership,
                        drains,
                        end,
                    }),
                })
            }
            // The driver settles a refusal as the error it is for the caller; the
            // other half of the pattern stands for a receipt that carries one.
            Ok(CommandReceipt {
                reply: CommandReply::Rejected(rejection),
                ..
            })
            | Err(ClientError::Rejected(rejection)) => {
                // A refusal that is no fault of the numbers says no registration of the
                // start ever got a name on the session. Left open, the session keeps
                // the refusal under the first number, and would answer a registration
                // made again for the start and the same claims with the same refusal
                // for as long as it lives. So it is this registration's to close, and the start is free
                // to register again. Not so a refusal for a fault of the numbers: the
                // session took commands before, and may be another registration's of
                // the start. The claim is the first command a registration sends, so
                // its refusal for no fault of the numbers was applied as the first
                // command on the session.
                if !rejection.is_fault_of_the_numbers() {
                    let _ = requests.try_send(DriverRequest::OwnsSession);
                }
                Err(ClientError::Rejected(rejection))
            }
            Ok(_) => Err(ClientError::Protocol(
                "the directory answered the AcquireAll with another reply".into(),
            )),
            Err(error) => Err(error),
        }
    }

    /// The session the directory opened for this registration.
    pub fn session(&self) -> SessionId {
        self.inner.session
    }

    /// The process start the session is bound to.
    pub fn boot(&self) -> BootId {
        self.inner.boot
    }

    /// The fence of a name the session holds.
    ///
    /// The writing side of the resource activates it, and refuses writes that carry an
    /// older fence.
    pub fn grant(&self, name: &ResourceName) -> Result<&GrantFence, NotHeld> {
        self.inner
            .grants
            .get(name)
            .ok_or_else(|| NotHeld { name: name.clone() })
    }

    /// Every name the session holds with its fence, in the order of the `AcquireAll`.
    pub fn holds(&self) -> &[Hold] {
        &self.inner.holds
    }

    /// The public key the session is bound to. A lookup of a name the session holds
    /// returns it with the holder.
    pub fn holder_key(&self) -> HolderKey {
        self.inner.key.public()
    }

    /// Prove that this registration is the holder of the grant `challenge` names: what
    /// the resource that gave the challenge out checks with
    /// [`verify_activation`](crate::holder::verify_activation).
    ///
    /// [`NotHeld`] when the session does not hold the name, or holds it under another
    /// grant than the one the challenge names: the proof would show nothing a resource
    /// accepts.
    pub fn prove_activation(
        &self,
        challenge: &HolderChallenge,
    ) -> Result<ActivationProof, NotHeld> {
        if self.grant(&challenge.fence.name)? != &challenge.fence {
            return Err(NotHeld {
                name: challenge.fence.name.clone(),
            });
        }
        Ok(self
            .inner
            .key
            .prove_activation(challenge, self.inner.session, self.inner.boot))
    }

    /// The local admission gate of the session.
    pub fn ownership(&self) -> Ownership {
        self.inner.ownership.clone()
    }

    /// Publish the endpoints of each offer and report the names ready, as one command.
    ///
    /// The holder activates its fence and finishes its startup reconciliation first. A
    /// pure resource publishes no endpoint. One invalid offer refuses the whole batch.
    pub async fn ready(
        &self,
        offers: impl IntoIterator<Item = Offer>,
    ) -> Result<CommandReceipt, ClientError> {
        let mut publications = Vec::new();
        for offer in offers {
            let hold = self.hold(&offer.name)?;
            publications.push(Publication {
                hold,
                endpoints: offer.endpoints,
            });
        }
        self.send(SessionCommand::Ready { publications }).await
    }

    /// Return held names to `Starting`, keeping their grants and endpoints.
    pub async fn suspend(
        &self,
        names: impl IntoIterator<Item = ResourceName>,
    ) -> Result<CommandReceipt, ClientError> {
        let mut holds = Vec::new();
        for name in names {
            holds.push(self.hold(&name)?);
        }
        self.send(SessionCommand::Suspend { holds }).await
    }

    /// Add an endpoint to an empty slot, replace the endpoint a slot holds, or withdraw
    /// it.
    ///
    /// `expected` is the endpoint id the slot has to hold: `None` requires an empty slot.
    /// `replacement` of `None` withdraws. A report that names an endpoint a newer
    /// activation already replaced is refused with `StaleTarget`.
    pub async fn replace_endpoint(
        &self,
        name: &ResourceName,
        slot: EndpointSlot,
        expected: Option<EndpointId>,
        replacement: Option<EndpointSpec>,
    ) -> Result<CommandReceipt, ClientError> {
        let hold = self.hold(name)?;
        self.send(SessionCommand::ReplaceEndpoint {
            hold,
            slot,
            expected,
            replacement,
        })
        .await
    }

    #[cfg(feature = "cache")]
    pub(crate) async fn publish_endpoint(
        &self,
        names: impl IntoIterator<Item = (ResourceName, Option<EndpointId>)>,
        endpoint: EndpointSpec,
    ) -> Result<CommandReceipt, ClientError> {
        let publications = names
            .into_iter()
            .map(|(name, previous)| {
                Ok(EndpointPublication {
                    hold: self.hold(&name)?,
                    previous,
                })
            })
            .collect::<Result<Vec<_>, ClientError>>()?;
        self.send(SessionCommand::PublishEndpoint {
            publications,
            endpoint,
        })
        .await
    }

    #[cfg(feature = "cache")]
    pub(crate) async fn withdraw_endpoint(
        &self,
        names: &[ResourceName],
        slot: EndpointSlot,
        endpoint: EndpointId,
    ) -> Result<CommandReceipt, ClientError> {
        let holds = names
            .iter()
            .map(|name| self.hold(name))
            .collect::<Result<_, _>>()?;
        self.send(SessionCommand::WithdrawEndpoint {
            holds,
            slot,
            endpoint,
        })
        .await
    }

    /// Withdraw routing for every name of the session and keep the grants, so work in
    /// flight can finish. The session keeps renewing until it closes.
    ///
    /// The session takes no new work from the moment this is called, before the
    /// directory hears of the drain: [`Ownership::admit`] refuses it with
    /// [`ClientError::Draining`], while what was in flight may finish. Once the drain
    /// is applied it is one way: no command of the session makes it routable again, and
    /// the session admits no work again.
    ///
    /// What the call comes to says whether the session admits again:
    ///
    /// * `Ok`: the drain was applied, or was before. The session admits no work again.
    /// * [`ClientError::Unavailable`]: no node took the drain; [`ClientError::Refused`]:
    ///   a node refused the request before anything entered its log. The drain changed
    ///   nothing either way, and the session admits again, unless the session was
    ///   drained before or another drain is under way: the directory keeps a drained
    ///   session drained.
    /// * [`ClientError::Rejected`]: the directory refused the drain for good. The
    ///   session is not drained, and admits again on the same conditions. Whatever a
    ///   drain answered with no answer left open, this decides: the directory refuses
    ///   no drain of a session it drained. A refusal for a fault of the numbers is
    ///   another matter: the directory may then refuse every command after it, the
    ///   close included, and the session is of no use until the registration is
    ///   dropped.
    /// * [`ClientError::Indeterminate`]: a node may have taken the drain and did not
    ///   say what it came to. The drain is sent again under its number, and until it settles the
    ///   session takes no new work: [`Registration::settle`] says what it came to.
    /// * [`ClientError::Protocol`]: a node answered with what is no answer to a drain.
    ///   Whether the session is drained is not known, so it goes on taking no new
    ///   work. A drain that comes to nothing after that opens nothing; one the
    ///   directory applies ends the question, and one it refuses for good answers it.
    ///   The number of that drain is spent here whether or not the directory took it:
    ///   did it not, every command after it is refused as a gap in the numbers.
    /// * [`ClientError::ClusterMismatch`]: a node serves another cluster. The session
    ///   is over.
    /// * [`ClientError::Lost`]: the session is over.
    ///
    /// A caller that gives up on the call changes none of this. A caller that gives up
    /// before the drain was handed to the driver leaves the session as it was, as if
    /// it had not asked: the driver is told of the ask taken back, and opens the gate
    /// again unless something else keeps it closed.
    pub async fn drain(&self) -> Result<CommandReceipt, ClientError> {
        let (reply, receipt) = oneshot::channel();
        let waiter = Waiter::impatient(reply);
        let request = DriverRequest::Send {
            body: SessionCommand::Drain,
            waiter,
        };
        // The ask is counted and the gate is touched before anything is waited for:
        // taking no new work is the safe side, come what may of the command, and the
        // driver opens the gate again after a drain came to nothing only once it
        // received every drain asked for.
        let mut intent = self.inner.drains.ask();
        self.inner.ownership.drain();
        let permit = self
            .inner
            .requests
            .reserve()
            .await
            .map_err(|_| self.ended())?;
        permit.send(request);
        intent.handed_over();
        receipt.await.map_err(|_| self.ended())?
    }

    /// Wait for the outcome of the command sent under `seq`, whose result was reported
    /// as [`ClientError::Indeterminate`].
    ///
    /// The command is resent with its original sequence number until the directory
    /// answers. A command that settled before this is called is answered with what it
    /// came to. [`ClientError::NothingPending`] when no command under `seq` was reported
    /// unknown, or when its outcome is not kept any more.
    ///
    /// A node that refuses the command before its log settles nothing, whichever node
    /// took it before: the command is sent to the next node. Should every node keep
    /// refusing it for longer than the client gives an operation, counted while the
    /// command is in flight and not while a renew parks it, nothing can settle it and
    /// nothing goes past it: the session ends, and this call hears
    /// [`ClientError::Lost`] with [`crate::client::LostReason::Refused`].
    pub async fn settle(&self, seq: CommandSeq) -> Result<CommandReceipt, ClientError> {
        let (reply, receipt) = oneshot::channel();
        // The caller waits until the command is decided or the session is lost, however
        // many attempts stay without an answer.
        let waiter = Waiter::patient(reply);
        self.inner
            .requests
            .send(DriverRequest::Settle { seq, waiter })
            .await
            .map_err(|_| self.ended())?;
        receipt.await.map_err(|_| self.ended())?
    }

    /// Release every name of the session and stop renewing.
    ///
    /// For this process the session is over from the moment this is called: nothing is
    /// admitted any more and [`Ownership::lost`] says `Closed`, whatever the directory
    /// comes to make of the close. The call itself waits until the close is decided or
    /// the session is lost, however many attempts that takes: the registration goes with
    /// it, so nobody could ask again for the outcome of a close that was not answered.
    ///
    /// A caller that gives up while the queue of the driver is full leaves the session
    /// ended here, and the close not yet asked of the directory. Should nobody hold the
    /// registration any more, the driver closes it on its own; a holder that does can
    /// ask again.
    ///
    /// A command of the session that every node keeps refusing before its log, after a
    /// node may have taken it, ends the session once the client has given it the time
    /// of an operation while it was in flight, and this call hears
    /// [`ClientError::Lost`] with
    /// [`crate::client::LostReason::Refused`]. The close is not asked of the directory
    /// then, unless it is the close that is refused: the names stay held at the
    /// directory until its lease runs out.
    pub async fn close(self) -> Result<CommandReceipt, ClientError> {
        let (reply, receipt) = oneshot::channel();
        let waiter = Waiter::patient(reply);
        let request = DriverRequest::Send {
            body: SessionCommand::Close,
            waiter,
        };
        // As for a drain: the session is ended here before anything is waited for.
        self.inner.ownership.close();
        self.inner
            .requests
            .reserve()
            .await
            .map_err(|_| self.ended())?
            .send(request);
        receipt.await.map_err(|_| self.ended())?
    }

    /// The name with its grant, which every change of a held name carries.
    fn hold(&self, name: &ResourceName) -> Result<Hold, ClientError> {
        let fence = self.grant(name)?.clone();
        Ok(Hold::new(name.clone(), fence))
    }

    /// Incremental ownership changes wait for the serial driver to settle an
    /// ambiguous result with the original sequence number, just like initial acquisition.
    pub(super) async fn confirmed(
        &self,
        body: SessionCommand,
    ) -> Result<CommandReceipt, ClientError> {
        let (reply, receipt) = oneshot::channel();
        self.inner
            .requests
            .send(DriverRequest::Send {
                body,
                waiter: Waiter::patient(reply),
            })
            .await
            .map_err(|_| self.ended())?;
        receipt.await.map_err(|_| self.ended())?
    }

    pub(super) fn activation_for(&self, challenge: &HolderChallenge) -> ActivationProof {
        self.inner
            .key
            .prove_activation(challenge, self.inner.session, self.inner.boot)
    }

    /// Hand a command to the driver and wait for its reply.
    async fn send(&self, body: SessionCommand) -> Result<CommandReceipt, ClientError> {
        let (reply, receipt) = oneshot::channel();
        let waiter = Waiter::impatient(reply);
        self.inner
            .requests
            .send(DriverRequest::Send { body, waiter })
            .await
            .map_err(|_| self.ended())?;
        receipt.await.map_err(|_| self.ended())?
    }

    /// The error for a driver that is gone: how the session ended if it did. What the
    /// driver said comes first; a close asked by the holder closed the gate before
    /// the driver ended anything, and says nothing of why it ended.
    fn ended(&self) -> ClientError {
        match self.inner.end.get().or_else(|| self.inner.ownership.loss()) {
            Some(reason) => ClientError::Lost(reason),
            None => ClientError::Protocol("the session driver is gone".into()),
        }
    }
}
