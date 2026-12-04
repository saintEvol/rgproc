//! Fixed identities, so that a test reads as a fixture rather than a random draw.

use rgproc::id::ClusterId;
#[cfg(feature = "server")]
use rgproc::id::NodeId;
use rgproc::resource::ResourceName;

pub(crate) struct TestIds {
    pub cluster: ClusterId,
}

impl TestIds {
    /// A fixed cluster identity.
    pub(crate) const fn regression() -> Self {
        Self {
            cluster: ClusterId::from_uuid(uuid::Uuid::from_u128(
                0x5eed_0000_0000_4000_8000_0000_0000_0001,
            )),
        }
    }
}

/// Parse a resource name of the example namespace.
pub(crate) fn name(value: &str) -> ResourceName {
    ResourceName::parse(value).expect("the test resource names are valid")
}

/// The voters given by number.
#[cfg(feature = "server")]
pub(crate) fn node_ids(voters: &[u64]) -> Vec<NodeId> {
    voters.iter().map(|voter| NodeId::new(*voter)).collect()
}
