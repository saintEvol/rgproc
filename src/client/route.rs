use crate::protocol::LeaderHint;

/// Where the next request goes.
#[derive(Debug, Default)]
pub(crate) struct Route {
    /// The leader a node named, which takes precedence over the seeds.
    pub(crate) leader: Option<LeaderHint>,
    /// The seed to try when no leader is known.
    pub(crate) cursor: usize,
}
