use std::future::Future;
use std::pin::Pin;

use tokio::time::Sleep;

use crate::client::attempt_failure::AttemptFailure;
use crate::client::transport::WatchStream;

type ConnectFuture = Pin<Box<dyn Future<Output = Result<WatchStream, AttemptFailure>> + Send>>;

pub(super) enum Phase {
    /// No stream is open; the next poll connects.
    Idle,
    /// Waiting before the next attempt to connect.
    Pausing(Pin<Box<Sleep>>),
    Connecting(ConnectFuture),
    Streaming(WatchStream),
    /// The watch ended with a result the caller already received.
    Done,
}
