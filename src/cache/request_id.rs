use std::fmt;

use uuid::Uuid;

/// The identity of one change request, minted by its caller before it is sent.
///
/// A request that is sent again under its id is answered with the receipt of its
/// first application, and changes nothing a second time.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub struct RequestId(Uuid);

impl RequestId {
    pub fn mint() -> Self {
        Self(Uuid::new_v4())
    }
}

impl fmt::Display for RequestId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}
