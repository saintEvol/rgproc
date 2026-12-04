//! Endpoint slots and their protocol-defined addressing descriptions.

mod endpoint_address;
mod endpoint_description;
mod endpoint_protocol;
mod endpoint_slot;
mod endpoint_spec;

pub use endpoint_address::EndpointAddress;
pub use endpoint_description::EndpointDescription;
pub use endpoint_protocol::EndpointProtocol;
pub use endpoint_slot::EndpointSlot;
pub use endpoint_spec::EndpointSpec;
