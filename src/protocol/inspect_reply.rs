use serde::Deserialize;
use serde::Serialize;

use crate::protocol::Authority;
use crate::server::state_machine::DirectoryView;

/// The answer to an inspection.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InspectReply {
    pub authority: Authority,
    pub view: DirectoryView,
}
