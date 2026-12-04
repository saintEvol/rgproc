//! One logical request: it follows leader hints and moves between seeds until a node
//! answers or the deadline passes.

use std::time::Duration;

use serde::Serialize;
use serde::de::DeserializeOwned;
use tokio::time::Instant;

use crate::client::ExchangeOutcome;
use crate::client::SharedTransport;
use crate::client::attempt::Attempt;
use crate::id::ClusterId;

use crate::protocol::NodeReply;
use crate::protocol::UnavailableReason;

/// Exchange `body` on `path` within the operation timeout.
pub(crate) async fn exchange<B, T>(
    transport: &SharedTransport,
    path: &str,
    body: &B,
) -> ExchangeOutcome<T>
where
    B: Serialize + ?Sized,
    T: DeserializeOwned,
{
    let deadline = Instant::now() + transport.timings.operation_timeout;
    exchange_until(transport, path, body, deadline).await
}

/// Exchange `body` on `path` until `deadline`.
///
/// A node that forwards the request did not take it, so the request simply goes to the
/// leader it names. A node that took the request and lost it, or an attempt that may
/// have reached a node, marks the request as submitted: its outcome is then unknown.
pub(crate) async fn exchange_until<B, T>(
    transport: &SharedTransport,
    path: &str,
    body: &B,
    deadline: Instant,
) -> ExchangeOutcome<T>
where
    B: Serialize + ?Sized,
    T: DeserializeOwned,
{
    let attempt = transport.timings.attempt_timeout;
    run(transport, path, body, deadline, attempt, false).await
}

/// Exchange one numbered command of a session on `path` until `deadline`.
///
/// As [`exchange_until`]. The command is one of a numbered series besides: a node may
/// have taken it in an attempt before this one, so what another node says of it does
/// not settle it. Its outcome stays unknown, and is asked for under its identity.
pub(crate) async fn exchange_command_until<B, T>(
    transport: &SharedTransport,
    path: &str,
    body: &B,
    deadline: Instant,
) -> ExchangeOutcome<T>
where
    B: Serialize + ?Sized,
    T: DeserializeOwned,
{
    let attempt = transport.timings.attempt_timeout;
    run(transport, path, body, deadline, attempt, true).await
}

#[cfg(all(test, any(feature = "server", feature = "cache")))]
mod tests;

/// Exchange `body` on `path` until `deadline`, giving each attempt up to `attempt`.
///
/// For a request a node works on for long before it answers, where cutting an attempt
/// short only begins the work again.
pub(crate) async fn exchange_attempts<B, T>(
    transport: &SharedTransport,
    path: &str,
    body: &B,
    deadline: Instant,
    attempt: Duration,
) -> ExchangeOutcome<T>
where
    B: Serialize + ?Sized,
    T: DeserializeOwned,
{
    debug_assert!(
        attempt > transport.timings.connect_timeout(),
        "an attempt no longer than the time a connection is given cannot tell a node\
         that cannot be reached from one that may have taken the request"
    );
    run(transport, path, body, deadline, attempt, false).await
}

/// Exchange `body` on `path` until `deadline`. `numbered` says whether the request is
/// one command of a numbered series of a session.
#[allow(clippy::too_many_arguments)]
async fn run<B, T>(
    transport: &SharedTransport,
    path: &str,
    body: &B,
    deadline: Instant,
    attempt: Duration,
    numbered: bool,
) -> ExchangeOutcome<T>
where
    B: Serialize + ?Sized,
    T: DeserializeOwned,
{
    let mut submitted = false;
    // Why a node said it could not answer.
    let mut reported: Option<UnavailableReason> = None;
    // Why the last attempt failed before any node answered.
    let mut failed: Option<UnavailableReason> = None;
    // Whether a node of the cluster the caller fixed was reached.
    let mut reached_cluster = false;
    // A node of another cluster that was reached, the first one.
    let mut elsewhere: Option<ClusterId> = None;
    // Attempts in a row that went to a seed and did not reach it. A leader a node
    // named that is not reached clears the row: it is no seed.
    let mut unreachable_in_a_row = 0usize;
    // Attempts in a row that reached a node of another cluster.
    let mut elsewhere_in_a_row = 0usize;

    // The first attempt is made whatever time is left: a short operation still asks
    // once. Every later one only gets its whole time. An attempt cut shorter than a
    // connection is given cannot tell a node that cannot be reached from one that may
    // have taken the request, which is what the rows below count on.
    let mut first = true;
    while {
        let remaining = deadline.saturating_duration_since(Instant::now());
        !remaining.is_zero() && (first || remaining >= attempt)
    } {
        first = false;
        let (target, hinted) = transport.router.next_hop();
        let remaining = deadline.saturating_duration_since(Instant::now());
        let timeout = attempt.min(remaining);
        let attempt = transport.post_to(&target, path, body, timeout).await;

        let retry = match attempt {
            Attempt::Replied(reply) => {
                unreachable_in_a_row = 0;
                if reply.cluster() != transport.cluster {
                    // That node is never used for this cluster, and what it says of a
                    // leader is not followed. Another seed may serve the cluster; once
                    // every one led to a node of another cluster, the caller learns of it.
                    elsewhere.get_or_insert(reply.cluster());
                    elsewhere_in_a_row += 1;
                    transport.router.rotate();
                    elsewhere_in_a_row < transport.router.seed_count()
                } else {
                    elsewhere_in_a_row = 0;
                    // A node of the cluster answered, so the directory is reachable
                    // wherever it is, even when the leader it names is not.
                    reached_cluster = true;
                    match reply {
                        NodeReply::Answered {
                            revision, value, ..
                        } => {
                            return ExchangeOutcome::Answered { revision, value };
                        }
                        // A node may have taken the command in an attempt before this
                        // one. What another node says of the command does not settle it
                        // then: its outcome stays unknown, and is asked for under its
                        // identity. A request that is no command of a series has no
                        // identity to keep: a read, or a management request that is
                        // idempotent, is refused and done.
                        NodeReply::Refused { .. } if submitted && numbered => {
                            // The next attempt starts from the next seed: a node
                            // that may have what became of the command.
                            transport.router.rotate();
                            return ExchangeOutcome::Unresolved {
                                submitted: true,
                                reason: failed.unwrap_or(UnavailableReason::Timeout),
                            };
                        }
                        NodeReply::Refused { reason, .. } => {
                            // The node refused the request before its log. A command
                            // keeps its number, and may have been taken by a node
                            // before: the next attempt starts from the next seed, and
                            // may reach a node that knows what became of it.
                            if numbered {
                                transport.router.rotate();
                            }
                            return ExchangeOutcome::Refused { reason };
                        }
                        NodeReply::Forward { leader, .. } => {
                            if leader.is_none() {
                                reported = Some(UnavailableReason::NoLeader);
                            }
                            transport.router.follow(leader);
                            true
                        }
                        NodeReply::Unknown { leader, .. } => {
                            submitted = true;
                            transport.router.follow(leader);
                            true
                        }
                        // A node that spent on the request the time it gives one, as a
                        // leader waiting for a learner, has nothing more for it, and
                        // another node would begin the same wait again. The caller is
                        // told, and decides whether to ask again.
                        NodeReply::Unavailable {
                            reason: UnavailableReason::Timeout,
                            ..
                        } => {
                            return ExchangeOutcome::Unresolved {
                                submitted,
                                reason: UnavailableReason::Timeout,
                            };
                        }
                        NodeReply::Unavailable { reason, .. } => {
                            reported = Some(reason);
                            transport.router.rotate();
                            true
                        }
                    }
                }
            }
            Attempt::Failed(failure) => {
                tracing::debug!(target: "rgproc::client", "{failure}");
                elsewhere_in_a_row = 0;
                if failure.maybe_sent() {
                    // A node may have taken the request: keep looking for its answer.
                    submitted = true;
                    unreachable_in_a_row = 0;
                } else if hinted {
                    // A leader a node named is no seed. That it is not reached says
                    // nothing of the seeds, which are tried in their order from the
                    // one after that which named it. A seed that is reached and names
                    // the same leader again has it tried again, and so on until the
                    // time is up: the exchange then ends as one that reached nothing.
                    unreachable_in_a_row = 0;
                } else {
                    unreachable_in_a_row += 1;
                }
                failed = Some(failure.to_unavailable());
                transport.router.rotate();
                // Every seed was tried in a row and none was reached: the directory is
                // not reachable, and waiting longer does not change that.
                unreachable_in_a_row < transport.router.seed_count()
            }
        };

        if !retry {
            break;
        }
        let remaining = deadline.saturating_duration_since(Instant::now());
        if !remaining.is_zero() {
            tokio::time::sleep(transport.timings.retry_pause.min(remaining)).await;
        }
    }

    // No node of the cluster answered, and one of another cluster did: that is what the
    // caller has to know before anything else.
    if !reached_cluster && let Some(served) = elsewhere {
        return ExchangeOutcome::ClusterMismatch { served };
    }
    ExchangeOutcome::Unresolved {
        submitted,
        // What a node said about the directory describes it better than an attempt
        // that fell short of a node, such as the last one cut by the deadline.
        reason: reported.or(failed).unwrap_or(if reached_cluster {
            UnavailableReason::Timeout
        } else {
            UnavailableReason::Unreachable
        }),
    }
}
