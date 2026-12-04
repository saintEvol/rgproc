use rgproc::id::Target;

/// A gateway stopped. It names the activation that stopped, which is all the manager
/// can withdraw from the directory.
#[derive(Debug, Clone)]
pub struct GatewayExited {
    pub target: Target,
}
