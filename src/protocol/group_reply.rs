use serde::Deserialize;
use serde::Serialize;

use crate::server::state_machine::Located;

/// The answer to a member lookup: every ready member, possibly none.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GroupReply {
    pub members: Vec<Located>,
}
