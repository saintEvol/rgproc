use serde::Deserialize;
use serde::Serialize;

use crate::endpoint::EndpointSpec;
use crate::resource::ResourceName;

/// What a session publishes for one held name when it reports itself ready.
///
/// The session's grant supplies the fence; a caller only names the resource and lists
/// the endpoints to publish.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Offer {
    pub name: ResourceName,
    pub endpoints: Vec<EndpointSpec>,
}

impl Offer {
    /// A pure resource that publishes no endpoint, such as an archive writer.
    pub fn resource(name: &ResourceName) -> Self {
        Self {
            name: name.clone(),
            endpoints: Vec::new(),
        }
    }

    /// A resource that publishes the given endpoints, one per slot.
    pub fn with_endpoints(
        name: &ResourceName,
        endpoints: impl IntoIterator<Item = EndpointSpec>,
    ) -> Self {
        Self {
            name: name.clone(),
            endpoints: endpoints.into_iter().collect(),
        }
    }
}
