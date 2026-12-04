//! Serving the connections of one listener.

use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::AtomicU32;
use std::sync::atomic::Ordering;
use std::time::Duration;

use tokio::net::TcpListener;
use tokio::sync::Semaphore;
use tokio::sync::watch;
use tokio::time::Sleep;
use tokio_rustls::TlsAcceptor;

use crate::https::Connection;
use crate::https::http;

/// How long a connected peer has to complete the handshake of the channel. One that
/// connects and then says nothing holds no task and no socket for good.
const HANDSHAKE: Duration = Duration::from_secs(10);

/// How soon a listener that could not take a connection tries again.
const AFTER_FAILED_ACCEPT: Duration = Duration::from_millis(20);

/// How late it tries again at the latest: each failure in a row waits twice as long.
/// A process out of file descriptors needs time to get some back, and a listener that
/// keeps failing is not asked without end.
const AFTER_FAILED_ACCEPT_LATEST: Duration = Duration::from_secs(1);

/// Accept connections until `shutdown` says so, and serve each one with `serve`.
///
/// `most` is how many connections are served at the same time at most. One more is
/// closed at once: each holds a task and buffers, and a caller keeps few connections.
/// Each holds one as long as it stays open, a caller that keeps it alive for a next
/// request included. As many more may be shaking hands at the same time, each for at
/// most the time a handshake takes: a connection that never completes one holds no
/// more than that, and none of those served. A listener that takes as many connections
/// as come passes `None`.
///
/// The listening ends when `shutdown` turns to `true` and when the one that could stop
/// it is gone: both mean nothing is served any more. Nothing else ends it. A connection
/// that cannot be taken is that connection's loss, and the listener owns its socket, so
/// it is not given up: it is asked again after a wait that grows while it keeps
/// failing, and each doubling of the wait is said in the log. A connection that is
/// refused is said of the first refusal and of each doubling of their number. The
/// connections belong to the listening: when it ends, every connection still open is
/// closed. A service that stopped does not answer anything, not even on a connection a
/// caller keeps alive.
pub(crate) async fn listen<S, F>(
    listener: TcpListener,
    tls: TlsAcceptor,
    mut shutdown: watch::Receiver<bool>,
    most: Option<usize>,
    serve: S,
) -> io::Result<()>
where
    S: Fn(Connection, SocketAddr) -> F + Clone + Send + 'static,
    F: Future<Output = ()> + Send + 'static,
{
    let mut connections = tokio::task::JoinSet::new();
    let mut failed = 0u32;
    let mut wait = AFTER_FAILED_ACCEPT;
    // The wait of a listener that could not take a connection.
    let mut backoff: Option<Pin<Box<Sleep>>> = None;
    // The connections whose handshake is under way, and those that are served.
    let handshaking = most.map(|most| Arc::new(Semaphore::new(most)));
    let serving = most.map(|most| Arc::new(Semaphore::new(most)));
    let refusals = Arc::new(AtomicU32::new(0));
    loop {
        if *shutdown.borrow() {
            return Ok(());
        }
        tokio::select! {
            biased;
            stopped = shutdown.changed() => {
                if stopped.is_err() || *shutdown.borrow() {
                    return Ok(());
                }
            }
            // A connection that ended is reaped, so the set only holds the open ones.
            _ = connections.join_next(), if !connections.is_empty() => {}
            // A listener that could not take a connection asks again once its wait is
            // over. The wait is waited here, where a shutdown still comes first.
            _ = wait_over(&mut backoff), if backoff.is_some() => {
                backoff = None;
            }
            accepted = listener.accept(), if backoff.is_none() => {
                let (stream, peer) = match accepted {
                    Ok(accepted) => {
                        failed = 0;
                        wait = AFTER_FAILED_ACCEPT;
                        accepted
                    }
                    // One connection that could not be taken says nothing about the
                    // next. The listener is not given up.
                    Err(error) => {
                        failed = failed.saturating_add(1);
                        // Said of the first failure and of each doubling of the wait,
                        // not of every failure.
                        if failed.is_power_of_two() {
                            tracing::warn!(%error, failed, "the listener takes no connection");
                        }
                        backoff = Some(Box::pin(tokio::time::sleep(wait)));
                        wait = (wait * 2).min(AFTER_FAILED_ACCEPT_LATEST);
                        continue;
                    }
                };
                let waiting = handshaking
                    .as_ref()
                    .and_then(|handshaking| handshaking.clone().try_acquire_owned().ok());
                if handshaking.is_some() && waiting.is_none() {
                    refused(
                        &refusals,
                        peer,
                        "as many connections are shaking hands as the listener takes at once",
                    );
                    continue;
                }
                let tls = tls.clone();
                let serve = serve.clone();
                let serving = serving.clone();
                let refusals = Arc::clone(&refusals);
                connections.spawn(async move {
                    let accepted = tokio::time::timeout(HANDSHAKE, http::accept(&tls, stream)).await;
                    let connection = match accepted {
                        Ok(Ok(connection)) => connection,
                        Ok(Err(error)) => {
                            tracing::debug!(%peer, %error, "refused a connection");
                            return;
                        }
                        Err(_) => {
                            tracing::debug!(%peer, "refused a connection that completed no handshake");
                            return;
                        }
                    };
                    // The handshake is over. From here on the connection is one of those
                    // the listener serves at the same time.
                    let served = serving
                        .as_ref()
                        .and_then(|serving| serving.clone().try_acquire_owned().ok());
                    if serving.is_some() && served.is_none() {
                        refused(
                            &refusals,
                            peer,
                            "as many are served as the listener takes at once",
                        );
                        return;
                    }
                    drop(waiting);
                    serve(connection, peer).await;
                });
            }
        }
    }
}

/// Resolve once the wait of a listener that could not take a connection is over.
async fn wait_over(wait: &mut Option<Pin<Box<Sleep>>>) {
    if let Some(wait) = wait.as_mut() {
        wait.await;
    }
}

/// Say that a connection is refused: of the first refusal and of each doubling of
/// their number, not of every one.
fn refused(refused: &AtomicU32, peer: SocketAddr, why: &'static str) {
    let count = refused.fetch_add(1, Ordering::Relaxed).saturating_add(1);
    if count.is_power_of_two() {
        tracing::warn!(%peer, count, "a connection is refused: {why}");
    }
}
