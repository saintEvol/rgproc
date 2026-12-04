use serde::Deserialize;
use serde::Serialize;

use crate::endpoint::EndpointSlot;
use crate::id::EndpointId;
use crate::resource::ResourceName;

/// A command that violates the format of its own kind. The session is who it claims to
/// be; the content is still malformed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum InvalidRequest {
    /// A batch command carried no item.
    EmptyBatch,
    /// A batch carried more items than the directory accepts.
    BatchTooLarge,
    /// A batch named one name twice.
    DuplicateName { name: ResourceName },
    /// A publication used one slot twice.
    DuplicateSlot {
        name: ResourceName,
        slot: EndpointSlot,
    },
    /// A publication used one endpoint id twice.
    DuplicateEndpointId {
        name: ResourceName,
        endpoint: EndpointId,
    },
    /// A publication carries more endpoints than one member may have.
    EndpointLimit { name: ResourceName },
    /// An endpoint's target names another process start than the session's.
    TargetBootMismatch { name: ResourceName },
    /// An endpoint id differs from the one in its own target.
    EndpointIdMismatch { name: ResourceName },
    /// `expected` was `None` together with no replacement.
    EmptySlotOperation {
        name: ResourceName,
        slot: EndpointSlot,
    },
    /// A replacement carries the endpoint id it replaces.
    ReplacementReusesEndpointId {
        name: ResourceName,
        slot: EndpointSlot,
    },
    /// A replacement is published into another slot than the one it replaces.
    SlotMismatch {
        name: ResourceName,
        slot: EndpointSlot,
    },
}
