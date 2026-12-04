use crate::client::attempt_failure::AttemptFailure;
use crate::protocol::NodeReply;

/// What one request to one node came back with.
#[derive(Debug)]
pub(crate) enum Attempt<T> {
    /// The node answered with a reply it stands for.
    Replied(NodeReply<T>),
    /// The node did not answer with a node reply.
    Failed(AttemptFailure),
}
