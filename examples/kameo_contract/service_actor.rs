//! The gateway: one activation of the service, published behind the directory name.

use std::collections::BTreeMap;
use std::time::Duration;

use kameo::Actor;
use kameo::RemoteActor;
use kameo::actor::ActorRef;
use kameo::actor::WeakActorRef;
use kameo::error::ActorStopReason;
use kameo::error::Infallible;
use kameo::message::Context;
use kameo::message::Message;
use kameo::remote_message;
use libp2p::PeerId;
use rgproc::id::EndpointId;
use rgproc::id::Principal;
use rgproc::id::Target;
use rgproc::kameo_remote::SignedMessage;
use rgproc::kameo_remote::admit;
use rgproc::kameo_remote::authorize;
use rgproc::registration::Ownership;
use rgproc::resource::GrantFence;
use uuid::Uuid;

use super::activation_target::ActivationTarget;
use super::crash_gateway::CrashGateway;
use super::gateway_activated::GatewayActivated;
use super::gateway_args::GatewayArgs;
use super::gateway_exited::GatewayExited;
use super::operation::Operation;
use super::service_manager::ServiceManager;
use super::service_query::ServiceQuery;
use super::service_query_reply::ServiceQueryReply;
use super::service_reply::ServiceReply;
use super::service_request::ServiceRequest;

/// One activation of the service.
///
/// A native remote reference encodes only the actor id. A supervisor restart keeps that
/// id, so a call meant for the activation before the restart reaches this one: the
/// handler refuses it by the target it names.
#[derive(RemoteActor)]
#[remote_actor(id = "rgproc.example.service")]
pub struct ServiceActor {
    manager: ActorRef<ServiceManager>,
    /// The activation this instance is.
    published: Target,
    grant: GrantFence,
    ownership: Ownership,
    callers: BTreeMap<PeerId, Principal>,
    /// The side effect of the business: the calls that finished, by their id.
    finished: BTreeMap<Uuid, String>,
}

impl Actor for ServiceActor {
    type Args = GatewayArgs;
    type Error = Infallible;

    async fn on_start(args: GatewayArgs, actor_ref: ActorRef<Self>) -> Result<Self, Infallible> {
        // Every activation mints its own endpoint id. The args carry none, so a
        // restarted gateway is never published under the id of the one it replaces.
        let published = Target::new(args.boot, EndpointId::mint());
        let actor = Self {
            manager: args.manager.clone(),
            published,
            grant: args.grant,
            ownership: args.ownership,
            callers: args.callers,
            finished: BTreeMap::new(),
        };
        // From here on the manager holds the strong reference, and publishes this
        // activation.
        let _ = args
            .manager
            .tell(GatewayActivated {
                actor: actor_ref,
                target: published,
            })
            .await;
        Ok(actor)
    }

    async fn on_stop(
        &mut self,
        _actor_ref: WeakActorRef<Self>,
        _reason: ActorStopReason,
    ) -> Result<(), Infallible> {
        // The notification names the activation that stopped. That is what lets the
        // manager withdraw the matching endpoint, and nothing else.
        let _ = self
            .manager
            .tell(GatewayExited {
                target: self.published,
            })
            .await;
        Ok(())
    }
}

#[remote_message("rgproc.example.service.request")]
impl Message<SignedMessage<ServiceRequest>> for ServiceActor {
    type Reply = ServiceReply;

    async fn handle(
        &mut self,
        signed: SignedMessage<ServiceRequest>,
        _ctx: &mut Context<Self, Self::Reply>,
    ) -> ServiceReply {
        let msg = match authorize(&self.callers, ServiceRequest::CONTRACT, &signed) {
            Ok((_, msg)) => msg,
            Err(error) => {
                return ServiceReply::Refused {
                    reason: error.to_string(),
                };
            }
        };
        if let Err(refusal) = admit(
            &self.ownership,
            self.published,
            msg.target,
            &self.grant,
            &msg.fence,
        ) {
            return ServiceReply::Refused {
                reason: refusal.to_string(),
            };
        }

        if let Some(output) = self.finished.get(&msg.request_id) {
            return ServiceReply::Done {
                request_id: msg.request_id,
                output: output.clone(),
            };
        }

        let output = match msg.operation {
            Operation::Echo(text) => text,
            Operation::RecordThenWait { millis } => {
                // The call is done from the moment it is recorded. A caller whose reply
                // goes missing can still ask about it.
                self.finished
                    .insert(msg.request_id, format!("recorded and waited {millis} ms"));
                tokio::time::sleep(Duration::from_millis(millis)).await;
                return ServiceReply::Done {
                    request_id: msg.request_id,
                    output: format!("recorded and waited {millis} ms"),
                };
            }
        };
        self.finished.insert(msg.request_id, output.clone());
        ServiceReply::Done {
            request_id: msg.request_id,
            output,
        }
    }
}

#[remote_message("rgproc.example.service.query")]
impl Message<SignedMessage<ServiceQuery>> for ServiceActor {
    type Reply = ServiceQueryReply;

    async fn handle(
        &mut self,
        signed: SignedMessage<ServiceQuery>,
        _ctx: &mut Context<Self, Self::Reply>,
    ) -> ServiceQueryReply {
        match authorize(&self.callers, ServiceQuery::CONTRACT, &signed) {
            Ok((_, query)) => self.query(query),
            Err(error) => ServiceQueryReply::Refused {
                reason: error.to_string(),
            },
        }
    }
}

impl Message<ServiceQuery> for ServiceActor {
    type Reply = ServiceQueryReply;

    async fn handle(
        &mut self,
        msg: ServiceQuery,
        _ctx: &mut Context<Self, Self::Reply>,
    ) -> ServiceQueryReply {
        self.query(msg)
    }
}

impl ServiceActor {
    fn query(&self, msg: ServiceQuery) -> ServiceQueryReply {
        if let Err(refusal) = admit(
            &self.ownership,
            self.published,
            msg.target,
            &self.grant,
            &msg.fence,
        ) {
            return ServiceQueryReply::Refused {
                reason: refusal.to_string(),
            };
        }
        match self.finished.get(&msg.request_id) {
            Some(output) => ServiceQueryReply::Done {
                output: output.clone(),
            },
            None => ServiceQueryReply::Unknown,
        }
    }
}

impl Message<ActivationTarget> for ServiceActor {
    type Reply = Result<Target, Infallible>;

    async fn handle(
        &mut self,
        _msg: ActivationTarget,
        _ctx: &mut Context<Self, Self::Reply>,
    ) -> Self::Reply {
        Ok(self.published)
    }
}

impl Message<CrashGateway> for ServiceActor {
    type Reply = ();

    async fn handle(&mut self, _msg: CrashGateway, _ctx: &mut Context<Self, Self::Reply>) {
        panic!("the gateway crashes, as a crash of the gateway would");
    }
}
