use crate::id::Target;
use crate::resource::GrantFence;

/// The holder a caller means to talk to: the activation it resolved, and the grant
/// the name is held under.
///
/// Every request carries it. A host that is not this holder refuses, and the caller
/// resolves the name again.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) struct Holder {
    pub target: Target,
    pub fence: GrantFence,
}
