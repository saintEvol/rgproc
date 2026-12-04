use serde::Deserialize;
use serde::Serialize;

use crate::id::EndpointId;
use crate::resource::Hold;

/// A held name where a running service will publish its endpoint.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EndpointPublication {
    pub hold: Hold,
    /// The previous activation that may be replaced if it is still published.
    /// A slot already withdrawn by that activation is vacant.
    pub previous: Option<EndpointId>,
}
