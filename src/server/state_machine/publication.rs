use serde::Deserialize;
use serde::Serialize;

use crate::endpoint::EndpointSpec;
use crate::resource::Hold;

/// What one `Ready` publishes for one held name: every endpoint of the member,
/// together with the grant it is published under.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Publication {
    pub hold: Hold,
    pub endpoints: Vec<EndpointSpec>,
}
