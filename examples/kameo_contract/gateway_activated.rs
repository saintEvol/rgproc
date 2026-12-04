use rgproc::id::Target;

use super::service_actor::ServiceActor;

/// A gateway finished starting and is this activation.
#[derive(Debug, Clone)]
pub struct GatewayActivated {
    pub actor: kameo::actor::ActorRef<ServiceActor>,
    pub target: Target,
}
