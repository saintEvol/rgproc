//! The manager of the service: it owns the gateway, and it is the only one that
//! publishes and withdraws the endpoints of the name, one message at a time.

use kameo::Actor;
use kameo::RemoteActor;
use kameo::actor::ActorRef;
use kameo::actor::Spawn;
use kameo::error::Infallible;
use kameo::message::Context;
use kameo::message::Message;
use kameo::remote_message;
use kameo::reply::DelegatedReply;
use kameo::supervision::RestartPolicy;
use rgproc::client::ClientError;
use rgproc::endpoint::EndpointSlot;
use rgproc::endpoint::EndpointSpec;
use rgproc::id::BootId;
use rgproc::id::EndpointId;
use rgproc::id::Target;
use rgproc::kameo_remote::KameoBridge;
use rgproc::kameo_remote::SignedMessage;
use rgproc::kameo_remote::admit;
use rgproc::kameo_remote::authorize;
use rgproc::registration::Registration;
use rgproc::resource::Offer;
use rgproc::resource::ResourceName;
use rgproc::server::state_machine::Rejection;

use super::activation_target::ActivationTarget;
use super::control_action::ControlAction;
use super::control_reply::ControlReply;
use super::control_request::ControlRequest;
use super::crash_gateway::CrashGateway;
use super::gateway_activated::GatewayActivated;
use super::gateway_args::GatewayArgs;
use super::gateway_exited::GatewayExited;
use super::gateway_settings::GatewaySettings;
use super::manager_args::ManagerArgs;
use super::service_actor::ServiceActor;
use super::service_event::ServiceEvent;
use super::service_query::ServiceQuery;

/// The slot the manager publishes itself in, for the calls that control the gateway.
const CONTROL: &str = "control";

/// Owns the gateway of the service and serializes what the directory holds for it.
#[derive(RemoteActor)]
#[remote_actor(id = "rgproc.example.service_manager")]
pub struct ServiceManager {
    registration: Registration,
    resource: ResourceName,
    /// The slot the gateway is published in.
    slot: EndpointSlot,
    bridge: KameoBridge,
    /// The process start the gateway belongs to.
    boot: BootId,
    /// The strong reference to the gateway. A gateway that is replaced is released.
    current: Option<ActorRef<ServiceActor>>,
    /// What a gateway is started with, besides the manager that supervises it.
    gateway: GatewaySettings,
    /// The endpoint id the directory holds for the gateway slot.
    published: Option<EndpointId>,
    /// The endpoint of the manager itself, which goes into the directory together with
    /// the first activation of the gateway. It is `None` when it could not be built.
    control: Option<EndpointSpec>,
    late_exits_refused: u64,
    events: tokio::sync::mpsc::UnboundedSender<ServiceEvent>,
}

impl Actor for ServiceManager {
    type Args = ManagerArgs;
    type Error = Infallible;

    async fn on_start(args: ManagerArgs, actor_ref: ActorRef<Self>) -> Result<Self, Infallible> {
        // The manager is an activation of the process start too: it mints its own
        // endpoint id here, and is published with the first gateway.
        let target = Target::new(args.boot, EndpointId::mint());
        let slot = EndpointSlot::parse(CONTROL).expect("the slot name is valid");
        let control = match args.bridge.endpoint(&actor_ref, target, slot).await {
            Ok(control) => Some(control),
            Err(error) => {
                let _ = args.events.send(ServiceEvent::Failed {
                    error: format!("the endpoint of the manager could not be built: {error}"),
                });
                None
            }
        };
        let mut manager = Self {
            registration: args.registration,
            resource: args.resource,
            slot: args.slot,
            bridge: args.bridge,
            boot: args.boot,
            current: None,
            gateway: GatewaySettings {
                boot: args.boot,
                grant: args.grant,
                ownership: args.ownership,
                callers: args.callers,
            },
            published: None,
            control,
            late_exits_refused: 0,
            events: args.events,
        };
        // Nothing is published without the endpoint of the manager.
        if manager.control.is_some() {
            manager.start_gateway(actor_ref).await;
        }
        Ok(manager)
    }
}

impl ServiceManager {
    /// Start a gateway under supervision, hold its strong reference, and wait for its
    /// startup result before anything is published.
    async fn start_gateway(&mut self, manager: ActorRef<Self>) -> ActorRef<ServiceActor> {
        // Every activation is started with the same settings and no endpoint id: it
        // mints its own.
        let factory = {
            let settings = self.gateway.clone();
            let manager = manager.clone();
            move || GatewayArgs {
                manager: manager.clone(),
                boot: settings.boot,
                grant: settings.grant.clone(),
                ownership: settings.ownership.clone(),
                callers: settings.callers.clone(),
            }
        };
        // A crash restarts the gateway. A normal stop, as a replacement does, does not.
        let gateway = ServiceActor::supervise_with(&manager, factory)
            .restart_policy(RestartPolicy::Transient)
            .spawn()
            .await;
        self.current = Some(gateway.clone());
        gateway.wait_for_startup_with_result(|_result| ()).await;
        gateway
    }

    /// Publish a new activation of the gateway, replacing the endpoint the slot holds.
    ///
    /// An activation the directory holds already is left as it is: a gateway announces
    /// its activation when it starts, and its manager may have published it from the
    /// call that started it.
    async fn publish(&mut self, actor: ActorRef<ServiceActor>, target: Target) {
        if self.published == Some(target.endpoint) {
            return;
        }
        let endpoint = match self
            .bridge
            .endpoint(&actor, target, self.slot.clone())
            .await
        {
            Ok(endpoint) => endpoint,
            Err(error) => {
                self.report(ServiceEvent::Failed {
                    error: error.to_string(),
                });
                return;
            }
        };
        self.current = Some(actor);
        let outcome = match self.published.replace(target.endpoint) {
            // The first activation reports the name ready, together with the endpoint
            // of the manager. A `Ready` is the whole set of endpoints of the name, so
            // it carries both at once.
            None => {
                let endpoints = std::iter::once(endpoint).chain(self.control.clone());
                self.registration
                    .ready([Offer::with_endpoints(&self.resource, endpoints)])
                    .await
            }
            // A later one replaces the endpoint of the activation before it.
            Some(previous) => {
                self.registration
                    .replace_endpoint(
                        &self.resource,
                        self.slot.clone(),
                        Some(previous),
                        Some(endpoint),
                    )
                    .await
            }
        };
        match outcome {
            Ok(_) => self.report(ServiceEvent::Activated { target }),
            Err(error) => self.report(ServiceEvent::Failed {
                error: error.to_string(),
            }),
        }
    }

    /// Withdraw the endpoint of the activation that stopped, and only that one.
    async fn withdraw(&mut self, endpoint: EndpointId) {
        let outcome = self
            .registration
            .replace_endpoint(&self.resource, self.slot.clone(), Some(endpoint), None)
            .await;
        match outcome {
            Ok(_) => {
                if self.published == Some(endpoint) {
                    self.published = None;
                }
                self.report(ServiceEvent::Withdrawn { endpoint });
            }
            // A newer activation already took the slot. The directory refuses to drop
            // its endpoint, so a late notification of an old one changes nothing.
            Err(ClientError::Rejected(Rejection::StaleTarget { .. })) => {
                self.late_exits_refused += 1;
                self.report(ServiceEvent::LateExitRefused { endpoint });
            }
            Err(error) => self.report(ServiceEvent::Failed {
                error: error.to_string(),
            }),
        }
    }

    fn report(&self, event: ServiceEvent) {
        let _ = self.events.send(event);
    }
}

impl Message<GatewayActivated> for ServiceManager {
    type Reply = ();

    async fn handle(&mut self, msg: GatewayActivated, _ctx: &mut Context<Self, Self::Reply>) {
        self.publish(msg.actor, msg.target).await;
    }
}

impl Message<GatewayExited> for ServiceManager {
    type Reply = ();

    async fn handle(&mut self, msg: GatewayExited, _ctx: &mut Context<Self, Self::Reply>) {
        self.withdraw(msg.target.endpoint).await;
    }
}

#[remote_message("rgproc.example.service_manager.control")]
impl Message<SignedMessage<ControlRequest>> for ServiceManager {
    type Reply = DelegatedReply<ControlReply>;

    async fn handle(
        &mut self,
        signed: SignedMessage<ControlRequest>,
        ctx: &mut Context<Self, Self::Reply>,
    ) -> Self::Reply {
        let msg = match authorize(&self.gateway.callers, ControlRequest::CONTRACT, &signed) {
            Ok((_, msg)) => msg,
            Err(error) => return ctx.reply(ControlReply::refused(error)),
        };
        let Some(control) = &self.control else {
            return ctx.reply(ControlReply::refused("control is not published"));
        };
        if let Err(error) = admit(
            &self.gateway.ownership,
            control.target,
            msg.target,
            &self.gateway.grant,
            &msg.fence,
        ) {
            return ctx.reply(ControlReply::refused(error));
        }
        // The gateway a replacement takes the place of, which stops below.
        let mut replaced = None;
        let mut lookup = None;
        match msg.action {
            ControlAction::ReplaceGateway => {
                // The new gateway starts first, and is published before this is
                // answered: the reply names the activation the directory holds.
                replaced = self.current.take();
                let gateway = self.start_gateway(ctx.actor_ref().clone()).await;
                let target = gateway
                    .ask(ActivationTarget)
                    .send()
                    .await
                    .expect("the gateway that just started answers");
                self.publish(gateway, target).await;
            }
            ControlAction::CrashGateway => {
                if let Some(gateway) = &self.current {
                    let _ = gateway.tell(CrashGateway).await;
                }
            }
            ControlAction::ReportExit { endpoint } => self.withdraw(endpoint).await,
            ControlAction::Lookup { request_id } => {
                if let (Some(gateway), Some(endpoint)) = (&self.current, self.published) {
                    lookup = gateway
                        .ask(ServiceQuery {
                            request_id,
                            target: Target::new(self.boot, endpoint),
                            fence: self.gateway.grant.clone(),
                        })
                        .await
                        .ok();
                }
            }
        }
        let reply = ControlReply {
            published: self
                .published
                .map(|endpoint| Target::new(self.boot, endpoint)),
            late_exits_refused: self.late_exits_refused,
            lookup,
            refusal: None,
        };

        match replaced {
            // The old gateway is stopped once its replacement is published, and its
            // shutdown is waited for. A supervised gateway ends its shutdown by
            // notifying its supervisor, which is this actor: waiting inside the turn
            // of the message would hold the mailbox the shutdown needs. The reply is
            // sent once the shutdown is over.
            Some(replaced) => ctx.spawn(async move {
                let _ = replaced.stop_gracefully().await;
                let _ = replaced.wait_for_shutdown_result().await;
                reply
            }),
            None => ctx.reply(reply),
        }
    }
}
