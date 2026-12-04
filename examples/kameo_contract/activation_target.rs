use super::service_actor::ServiceActor;

/// Asks a gateway for the activation it is, as its manager does right after it started.
///
/// It is a local message: the activation of a gateway is known in its own process
/// before anything is published.
#[derive(Debug, Clone)]
pub struct ActivationTarget;
