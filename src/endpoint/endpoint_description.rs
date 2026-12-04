use serde::Deserialize;
use serde::Serialize;

use crate::endpoint::EndpointAddress;
use crate::endpoint::EndpointProtocol;

/// The protocol of an endpoint and its bounded, verifiable addressing description.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EndpointDescription {
    pub protocol: EndpointProtocol,
    pub address: EndpointAddress,
}

impl EndpointDescription {
    pub fn new(protocol: EndpointProtocol, address: EndpointAddress) -> Self {
        Self { protocol, address }
    }
}
