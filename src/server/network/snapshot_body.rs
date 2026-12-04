//! The request body of one snapshot transfer as it leaves the leader.
//!
//! [`DirFrameProducer`] is pull based, so the body reads the next frame only when the
//! connection has room for it: the pace of the receiver limits the sender.

use std::io;
use std::time::Duration;

use futures::StreamExt;
use futures::stream;
use serde::Serialize;
use tokio::sync::watch;

use crate::server::network::snapshot_stream::encode;
use crate::server::storage::dir_transfer::DirFrameProducer;

/// The request body of one transfer, with a count of the frames it gave so far.
///
/// The count says whether the transfer moves: the voter on the other side limits how
/// fast the body is read, so a count that stands still means the voter stopped taking.
pub(crate) struct TransferBody {
    pub(crate) body: reqwest::Body,
    pub(crate) moved: watch::Receiver<u64>,
}

/// The request body of one transfer: the vote with the snapshot metadata, then every
/// frame `producer` yields.
pub(crate) fn request_body<T>(start: &T, producer: DirFrameProducer) -> io::Result<TransferBody>
where
    T: Serialize,
{
    let start = encode(start)?;
    let (moved, counted) = watch::channel(0u64);
    let frames = stream::try_unfold(producer, |mut producer| async move {
        let Some(frame) = producer.next_frame().await? else {
            return Ok(None);
        };
        let bytes = encode(&frame)?;
        Ok(Some((bytes, producer)))
    })
    .inspect(move |_| moved.send_modify(|frames| *frames += 1));
    let messages = stream::once(async move { Ok::<_, io::Error>(start) }).chain(frames);
    Ok(TransferBody {
        body: reqwest::Body::wrap_stream(messages),
        moved: counted,
    })
}

/// Resolve with `None` once the transfer began and then no frame of it moved for
/// `idle` in a row, and with `Some(frames)`, counting the frames, once every frame
/// was taken.
///
/// A transfer may take as long as the voter on the other side keeps taking it. One
/// that stands still is not going to end: the leader gives up on it, and lets Raft
/// start another. The end of the body is no transfer that stands still: what is waited
/// on then is the answer, which is given its own time by the caller.
///
/// A transfer begins with its first frame, which nobody asks for before the connection
/// is made. The client gives a connection, the handshake on it included, the time
/// `connecting`, so the first frame is given that and the idle time: a connection
/// that took its whole time still leaves the idle time for it, and the first frame
/// is asked for the moment the connection is made. A frame is asked for as the
/// connection has room for it, so a frame that is not asked for is a connection that
/// takes nothing.
pub(crate) async fn stalled(
    mut moved: watch::Receiver<u64>,
    idle: Duration,
    connecting: Duration,
) -> Option<u64> {
    match tokio::time::timeout(connecting.saturating_add(idle), moved.changed()).await {
        Ok(Ok(())) => {}
        // Every frame was taken, or nothing will be sent. The request says which.
        Ok(Err(_)) => return Some(*moved.borrow_and_update()),
        Err(_) => return None,
    }
    loop {
        let seen = *moved.borrow_and_update();
        tokio::select! {
            _ = tokio::time::sleep(idle) => {
                // A frame may have moved while this waited, and woken nothing: look once more.
                if *moved.borrow_and_update() == seen {
                    return None;
                }
            }
            changed = moved.changed() => match changed {
                Ok(()) => {}
                // Every frame was taken.
                Err(_) => return Some(*moved.borrow_and_update()),
            }
        }
    }
}

/// The pace no disk is slower than that stores a directory: what a voter took of a
/// snapshot is written at least this fast while it is drained and made durable.
const INSTALL_FLOOR: u64 = 4 * 1024 * 1024;

/// How long the voter is given to answer once it took every frame of a transfer.
///
/// It drains what it took, makes it durable and installs it, which takes longer the
/// more there was. A small snapshot is given the idle time, as anything is. A large
/// one the time to write it at [`INSTALL_FLOOR`], so that a voter that is still
/// installing is not reported as one that stopped.
pub(crate) fn answer_time(frames: u64, chunk_bytes: usize, idle: Duration) -> Duration {
    let taken = frames.saturating_mul(chunk_bytes as u64);
    idle.max(Duration::from_secs(taken / INSTALL_FLOOR))
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use tokio::sync::watch;

    use super::answer_time;
    use super::stalled;

    #[tokio::test(start_paused = true)]
    async fn a_transfer_that_keeps_moving_is_not_given_up_on() {
        let (moved, counted) = watch::channel(0u64);
        // Frames keep moving for three seconds, each within the idle time of the last.
        // Then the body ends.
        tokio::spawn(async move {
            for _ in 0..10 {
                tokio::time::sleep(Duration::from_millis(300)).await;
                moved.send_modify(|frames| *frames += 1);
            }
        });
        let begun = tokio::time::Instant::now();
        let watched = stalled(counted, Duration::from_secs(1), Duration::ZERO).await;
        assert_eq!(
            watched,
            Some(10),
            "a transfer that moves is not given up on"
        );
        assert_eq!(begun.elapsed(), Duration::from_secs(3));
    }

    #[tokio::test(start_paused = true)]
    async fn a_transfer_that_never_begins_stalls_after_the_time_of_a_connection_and_one_more() {
        let (moved, counted) = watch::channel(0u64);
        let begun = tokio::time::Instant::now();
        // A connection is given seven seconds, a frame another seven.
        let watched = stalled(counted, Duration::from_secs(7), Duration::from_secs(7)).await;
        assert_eq!(watched, None);
        // A listener that lets a connection in and says nothing is given up on after
        // the time of a connection and one idle time, counted from the request.
        assert_eq!(begun.elapsed(), Duration::from_secs(14));
        drop(moved);
    }

    #[tokio::test(start_paused = true)]
    async fn a_transfer_that_never_begins_is_given_the_connect_time_the_client_has() {
        let (moved, counted) = watch::channel(0u64);
        let begun = tokio::time::Instant::now();
        // The client gives a connection ten seconds: a connection that took its whole
        // time still leaves the idle time for the first frame.
        let watched = stalled(
            counted,
            Duration::from_millis(7500),
            Duration::from_secs(10),
        )
        .await;
        assert_eq!(watched, None);
        assert_eq!(begun.elapsed(), Duration::from_millis(17500));
        drop(moved);
    }

    #[tokio::test(start_paused = true)]
    async fn a_transfer_that_began_and_stood_still_stalls_after_the_idle_time() {
        let (moved, counted) = watch::channel(0u64);
        // One frame moves a second in. The body does not end: it stands still.
        tokio::spawn({
            let moved = moved.clone();
            async move {
                tokio::time::sleep(Duration::from_secs(1)).await;
                moved.send_modify(|frames| *frames += 1);
            }
        });
        let begun = tokio::time::Instant::now();
        let watched = stalled(counted, Duration::from_secs(2), Duration::ZERO).await;
        assert_eq!(watched, None);
        // The first frame came late in the time it has, and that time is not counted
        // against the frames after it.
        assert_eq!(begun.elapsed(), Duration::from_secs(3));
    }

    #[test]
    fn a_voter_is_given_the_time_to_drain_and_install_what_it_took() {
        let idle = Duration::from_millis(7500);
        let megabyte = 1024 * 1024;

        // A small snapshot is given the idle time, as anything is.
        assert_eq!(answer_time(0, megabyte, idle), idle);
        assert_eq!(answer_time(30, megabyte, idle), idle);

        // A large one the time to write it at the floor pace, which is more.
        let large = answer_time(1024, megabyte, idle);
        assert_eq!(large, Duration::from_secs(256));
        assert!(large > idle);
    }

    #[tokio::test(start_paused = true)]
    async fn a_transfer_whose_body_is_gone_ends_in_taking_and_not_in_stalling() {
        let (moved, counted) = watch::channel(0u64);
        drop(moved);
        let watched = stalled(counted, Duration::from_secs(1), Duration::ZERO).await;
        assert_eq!(watched, Some(0), "every frame of the body was taken");
    }
}
