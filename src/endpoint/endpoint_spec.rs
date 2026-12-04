use serde::Deserialize;
use serde::Serialize;

use crate::endpoint::EndpointDescription;
use crate::endpoint::EndpointSlot;
use crate::id::EndpointId;
use crate::id::Target;

/// One endpoint as published into a slot: the slot, the activation it reaches and how
/// to dial it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EndpointSpec {
    pub slot: EndpointSlot,
    pub endpoint_id: EndpointId,
    pub target: Target,
    pub description: EndpointDescription,
}

impl EndpointSpec {
    pub const fn new(slot: EndpointSlot, target: Target, description: EndpointDescription) -> Self {
        Self {
            slot,
            endpoint_id: target.endpoint,
            target,
            description,
        }
    }
}
