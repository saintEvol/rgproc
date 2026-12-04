use std::fmt;

/// Why one attempt did not produce a node reply.
#[derive(Debug)]
pub(crate) enum AttemptFailure {
    /// The node was never reached: nothing was sent.
    NotSent(String),
    /// The request may have reached the node: a timeout, a broken connection or an
    /// answer that is not a node reply.
    MaybeSent(String),
}

impl AttemptFailure {
    /// How the failure shows up to the caller.
    pub(crate) fn to_unavailable(&self) -> crate::protocol::UnavailableReason {
        match self {
            Self::NotSent(_) => crate::protocol::UnavailableReason::Unreachable,
            Self::MaybeSent(_) => crate::protocol::UnavailableReason::Timeout,
        }
    }

    /// Whether a node may have taken the request.
    pub(crate) fn maybe_sent(&self) -> bool {
        matches!(self, Self::MaybeSent(_))
    }
}

impl fmt::Display for AttemptFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotSent(detail) => write!(f, "the node was not reached: {detail}"),
            Self::MaybeSent(detail) => write!(f, "the outcome on the node is unknown: {detail}"),
        }
    }
}
