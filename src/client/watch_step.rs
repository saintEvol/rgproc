use std::task::Poll;

use crate::client::ClientError;
use crate::client::watch_event::WatchEvent;

/// What the poll loop does next.
pub(super) enum Step {
    Continue,
    Return(Poll<Option<Result<WatchEvent, ClientError>>>),
}
