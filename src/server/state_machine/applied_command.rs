use serde::Deserialize;
use serde::Serialize;

use crate::id::CommandSeq;

use crate::server::state_machine::CommandFingerprint;
use crate::server::state_machine::CommandReply;

/// The latest sequenced command a session applied, with the reply it produced.
///
/// A resend of that sequence number replays the reply when the digest matches. Successes
/// and determinate refusals are both kept.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AppliedCommand {
    pub seq: CommandSeq,
    pub fingerprint: CommandFingerprint,
    pub reply: CommandReply,
}
