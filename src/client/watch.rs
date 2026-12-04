//! Watching one name: a snapshot, then a snapshot after every change.
//!
//! The stream reconnects by itself. Whenever continuity breaks it first delivers an
//! interruption and then a fresh snapshot, so a view is never pieced together from two
//! nodes or from a node that is behind. A node that forwards the stream, or that has no
//! authoritative view, is left for another one, until the operation timeout ends the
//! stream with the last reason a node gave. While no node of the cluster answered, once
//! every seed led to a node of another cluster, that is what the caller hears, and at
//! once. A stream that stays silent, as one does over a connection that went dead in
//! one direction, is taken for broken too: a node says it is there whenever nothing
//! changed.

use std::collections::VecDeque;
use std::pin::Pin;
use std::task::Context;
use std::task::Poll;
use std::time::Duration;

use futures::Stream;
use tokio::time::Instant;

use crate::client::ClientError;
use crate::client::SharedTransport;
use crate::client::attempt_failure::AttemptFailure;
use crate::client::frame_error::FrameError;
use crate::client::watch_event::WatchEvent;
use crate::client::watch_phase::Phase;
use crate::client::watch_step::Step;
use crate::id::ClusterId;
use crate::id::Revision;
use crate::protocol::Interrupt;
use crate::protocol::UnavailableReason;
use crate::protocol::WATCH_HEARTBEAT;
use crate::protocol::WatchFrame;
use crate::protocol::WatchRequest;
use crate::resource::ResourceName;

/// The stream of views of one name.
pub struct Watch {
    transport: SharedTransport,
    request: WatchRequest,
    phase: Phase,
    /// The revision of the last view that was delivered.
    last_revision: Option<Revision>,
    /// When the watch gives up on getting or restoring a view. It counts from the first
    /// attempt, so a watch that is polled late is not over before it began. It is
    /// nothing once a view came: the next gap counts from when it opens.
    deadline: Option<Instant>,
    /// A node of another cluster met since the last view, the first one.
    elsewhere: Option<ClusterId>,
    /// Nodes of another cluster in a row since the last answer of any other kind. Once
    /// that is every seed, asking on changes nothing.
    elsewhere_in_a_row: usize,
    /// Whether a node of the cluster answered since the last gap opened. What was
    /// answered before it, a heartbeat or the interruption itself, says nothing of the
    /// cluster being reachable during it.
    answered: bool,
    /// Ends when the stream was silent for longer than a node lets pass. Every frame
    /// starts it over.
    silent: Pin<Box<tokio::time::Sleep>>,
    /// Whether the interruption of the current gap was already delivered.
    interruption_delivered: bool,
    /// The node forwarded this stream to another node, which ends it without a view.
    forwarded: bool,
    /// Whether the stream that is open delivered the view: if that stream ends, the
    /// view may be lost, and a gap begins.
    served: bool,
    /// The node said it has no authoritative view, which ends the stream the same way.
    declined: bool,
    /// Why a node of the cluster said it has no view, the last one. It stands over
    /// what a failed connection says: a node that could not be connected to says
    /// nothing of the cluster.
    pending_reason: Option<UnavailableReason>,
    /// Why the last connection to a node failed.
    failure: Option<UnavailableReason>,
    ready: VecDeque<WatchEvent>,
}

impl Watch {
    pub(crate) fn new(transport: SharedTransport, name: ResourceName) -> Self {
        let timings = transport.timings;
        Self {
            request: WatchRequest {
                cluster: transport.cluster,
                name,
            },
            transport,
            phase: Phase::Idle,
            last_revision: None,
            deadline: None,
            elsewhere: None,
            elsewhere_in_a_row: 0,
            answered: false,
            silent: Box::pin(tokio::time::sleep(silence_limit(timings))),
            interruption_delivered: false,
            forwarded: false,
            served: false,
            declined: false,
            pending_reason: None,
            failure: None,
            ready: VecDeque::new(),
        }
    }

    fn connect(&mut self) -> Step {
        let deadline = *self
            .deadline
            .get_or_insert_with(|| Instant::now() + self.transport.timings.operation_timeout);
        if Instant::now() >= deadline {
            return self.expired();
        }
        // The future owns what it needs, so it can live inside the watch.
        let transport = std::sync::Arc::clone(&self.transport);
        let request = self.request.clone();
        let target = self.transport.router.target();
        let timeout = self.transport.timings.attempt_timeout;
        self.phase = Phase::Connecting(Box::pin(async move {
            transport.watch_on(&target, &request, timeout).await
        }));
        Step::Continue
    }

    /// An attempt to connect failed: try another node, unless the time for a view ran
    /// out, in which case that is said at once rather than after one more pause.
    fn connect_failed(&mut self, failure: AttemptFailure) -> Step {
        self.transport.router.rotate();
        self.failure = Some(failure.to_unavailable());
        self.elsewhere_in_a_row = 0;
        if self
            .deadline
            .is_some_and(|deadline| Instant::now() >= deadline)
        {
            return self.expired();
        }
        self.phase = Phase::Pausing(Box::pin(tokio::time::sleep(
            self.transport.timings.retry_pause,
        )));
        Step::Continue
    }

    /// The time for a view ran out. No node of the cluster answered while one of another
    /// cluster did: that is what the caller has to know before anything else. Then
    /// what a node of the cluster said of itself, and then why the last connection
    /// failed.
    fn expired(&mut self) -> Step {
        if let Some(served) = self.elsewhere.filter(|_| !self.answered) {
            return self.finish(ClientError::ClusterMismatch {
                expected: self.transport.cluster,
                served,
            });
        }
        let reason = self
            .pending_reason
            .or(self.failure)
            .unwrap_or(UnavailableReason::NoLeader);
        self.finish(ClientError::Unavailable(reason))
    }

    /// The view lost continuity. The next snapshot follows the interruption.
    ///
    /// The time without a view counts from the first interruption: a connection that
    /// keeps breaking does not extend it, nor does announcing a gap that began
    /// unannounced.
    fn interrupt(&mut self, reason: Interrupt) {
        if self.interruption_delivered {
            return;
        }
        self.interruption_delivered = true;
        self.deadline
            .get_or_insert_with(|| Instant::now() + self.transport.timings.operation_timeout);
        self.gap_begins();
        self.ready.push_back(WatchEvent::Interrupted(reason));
    }

    /// A gap in the view begins. It is judged on what is answered during it: what was
    /// answered before, a heartbeat or the interruption itself included, says nothing
    /// of the cluster being reachable during it. Neither does how the stream before
    /// the gap ended.
    fn gap_begins(&mut self) {
        self.answered = false;
        self.elsewhere = None;
        self.elsewhere_in_a_row = 0;
        self.declined = false;
        self.forwarded = false;
    }

    /// The stream broke. A view that existed is interrupted and restored; none that
    /// did not is missed, and the next node is asked.
    fn stream_broke(&mut self) -> Step {
        if self.last_revision.is_none() {
            return self.connect_failed(AttemptFailure::MaybeSent(
                "the node fell silent before it gave a view".into(),
            ));
        }
        self.interrupt(Interrupt::Disconnected);
        // The node was reached, and its stream broke or fell silent: that is the last
        // connection that came to nothing, and not one that failed before it.
        self.failure = Some(UnavailableReason::Timeout);
        self.phase = Phase::Idle;
        Step::Continue
    }

    /// The stream that carried the view ended without a break being announced: the
    /// node that served it said it has no view to give any more. The interruption is
    /// announced by the snapshot that closes the gap, if one comes; the gap begins all
    /// the same, and the time without a view counts from here. A stream that carried no
    /// view, as one of a node that forwards or of another cluster, ends no gap; nor
    /// does one that ends in a gap that a frame already announced.
    fn view_may_be_lost(&mut self) {
        if std::mem::take(&mut self.served) && !self.interruption_delivered {
            self.deadline
                .get_or_insert_with(|| Instant::now() + self.transport.timings.operation_timeout);
            self.gap_begins();
        }
    }

    /// Count again from now how long the stream may stay silent.
    fn heard(&mut self) {
        let limit = silence_limit(self.transport.timings);
        self.silent.as_mut().reset(Instant::now() + limit);
    }

    fn finish(&mut self, error: ClientError) -> Step {
        self.phase = Phase::Done;
        Step::Return(Poll::Ready(Some(Err(error))))
    }

    fn on_frame(&mut self, frame: WatchFrame) -> Step {
        let served = frame.cluster();
        if served != self.transport.cluster {
            // That node is never used for this cluster, and what it says of a leader
            // is not followed. The next seed is asked. Once every seed led to a node of
            // another cluster, that is the answer, and at once: asking them again
            // would change nothing until the time for a view ran out. Unless a node of
            // the cluster answered since the last view: then what it said stands, as
            // it does when the time runs out.
            self.elsewhere.get_or_insert(served);
            self.elsewhere_in_a_row += 1;
            self.declined = true;
            self.transport.router.rotate();
            if !self.answered && self.elsewhere_in_a_row >= self.transport.router.seed_count() {
                // The first cluster met is named, as it is when the time runs out.
                return self.finish(ClientError::ClusterMismatch {
                    expected: self.transport.cluster,
                    served: self.elsewhere.unwrap_or(served),
                });
            }
            return Step::Continue;
        }
        self.answered = true;
        match frame {
            WatchFrame::Snapshot { revision, name, .. } => {
                if let Some(last) = self.last_revision {
                    if revision < last {
                        return self.finish(ClientError::Protocol(format!(
                            "a snapshot at {revision} is behind the delivered {last}"
                        )));
                    }
                    // A snapshot that no announced interruption precedes closes a gap
                    // the node recovered from itself.
                    self.interrupt(Interrupt::Disconnected);
                }
                self.last_revision = Some(revision);
                self.served = true;
                self.interruption_delivered = false;
                self.pending_reason = None;
                self.deadline = None;
                // What was met on the way to this view is left behind with it. What
                // was answered is kept until the next gap opens, which is when it
                // stops to say anything.
                self.elsewhere = None;
                self.elsewhere_in_a_row = 0;
                let cluster = self.transport.cluster;
                self.ready.push_back(WatchEvent::Snapshot {
                    cluster,
                    revision,
                    name,
                });
                Step::Continue
            }
            WatchFrame::Changed { revision, name, .. } => {
                let Some(last) = self.last_revision else {
                    return self.finish(ClientError::Protocol(
                        "a change arrived before any snapshot".into(),
                    ));
                };
                if revision <= last {
                    return self.finish(ClientError::Protocol(format!(
                        "a change at {revision} does not move past the delivered {last}"
                    )));
                }
                self.last_revision = Some(revision);
                self.served = true;
                let cluster = self.transport.cluster;
                self.ready.push_back(WatchEvent::Changed {
                    cluster,
                    revision,
                    name,
                });
                Step::Continue
            }
            // The node says it is there. That is no event.
            WatchFrame::KeepAlive { .. } => Step::Continue,
            WatchFrame::Interrupted { reason, .. } => {
                self.interrupt(reason);
                Step::Continue
            }
            WatchFrame::Forward { leader, .. } => {
                if leader.is_none() {
                    self.pending_reason = Some(UnavailableReason::NoLeader);
                }
                self.transport.router.follow(leader);
                self.forwarded = true;
                Step::Continue
            }
            // The node has no authoritative view, and ends the stream. The next
            // attempt goes to another node.
            WatchFrame::Unavailable { reason, .. } => {
                self.pending_reason = Some(reason);
                self.declined = true;
                self.transport.router.rotate();
                Step::Continue
            }
            // A node of the cluster refuses the watch, as one that does not understand
            // the request does. That is not left for another node to decide.
            WatchFrame::Refused { reason, .. } => self.finish(ClientError::Refused(reason)),
        }
    }

    /// The stream ended. A node that forwarded it, or that said it has no authoritative
    /// view, ends it without a view; otherwise a stream never ends while the node
    /// serves the watch.
    fn stream_ended(&mut self) -> Step {
        if self.declined {
            self.declined = false;
            self.view_may_be_lost();
            self.phase = Phase::Pausing(Box::pin(tokio::time::sleep(
                self.transport.timings.retry_pause,
            )));
            return Step::Continue;
        }
        // Another node is asked, but not at once: while no leader exists, every node
        // answers this way.
        if self.forwarded {
            self.forwarded = false;
            self.view_may_be_lost();
            self.phase = Phase::Pausing(Box::pin(tokio::time::sleep(
                self.transport.timings.retry_pause,
            )));
            return Step::Continue;
        }
        if self.last_revision.is_none() {
            return self.finish(ClientError::Protocol(
                "the watch stream ended before a snapshot".into(),
            ));
        }
        self.stream_broke()
    }
}

impl Stream for Watch {
    type Item = Result<WatchEvent, ClientError>;

    fn poll_next(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        // Every field is `Unpin`, so the state machine can hand phases around.
        let this = self.get_mut();
        loop {
            if let Some(event) = this.ready.pop_front() {
                return Poll::Ready(Some(Ok(event)));
            }

            // The phase is taken out for the duration of one step, so that the handlers
            // can replace it.
            let step = match std::mem::replace(&mut this.phase, Phase::Idle) {
                Phase::Done => {
                    this.phase = Phase::Done;
                    return Poll::Ready(None);
                }
                Phase::Idle => this.connect(),
                Phase::Pausing(mut sleep) => match sleep.as_mut().poll(context) {
                    Poll::Pending => {
                        this.phase = Phase::Pausing(sleep);
                        return Poll::Pending;
                    }
                    Poll::Ready(()) => Step::Continue,
                },
                Phase::Connecting(mut future) => match future.as_mut().poll(context) {
                    Poll::Pending => {
                        this.phase = Phase::Connecting(future);
                        return Poll::Pending;
                    }
                    Poll::Ready(Ok(stream)) => {
                        this.heard();
                        // A new stream carried nothing yet.
                        this.served = false;
                        this.phase = Phase::Streaming(stream);
                        Step::Continue
                    }
                    Poll::Ready(Err(failure)) => this.connect_failed(failure),
                },
                Phase::Streaming(mut stream) => match stream.as_mut().poll_next(context) {
                    Poll::Pending => {
                        // Silent for longer than a node lets pass. It may be gone, with
                        // the connection left half open: that is a stream that broke.
                        if this.silent.as_mut().poll(context).is_ready() {
                            this.heard();
                            this.stream_broke()
                        } else {
                            this.phase = Phase::Streaming(stream);
                            return Poll::Pending;
                        }
                    }
                    Poll::Ready(None) => this.stream_ended(),
                    Poll::Ready(Some(Err(error))) => match error {
                        FrameError::Decode(_) => {
                            this.finish(ClientError::Protocol(error.to_string()))
                        }
                        FrameError::Transport(_) | FrameError::Truncated => {
                            tracing::debug!(target: "rgproc::client", "{error}");
                            match this.last_revision {
                                None => this
                                    .connect_failed(AttemptFailure::MaybeSent(error.to_string())),
                                Some(_) => this.stream_broke(),
                            }
                        }
                    },
                    // The stream stays: more frames follow this one.
                    Poll::Ready(Some(Ok(frame))) => {
                        this.heard();
                        this.phase = Phase::Streaming(stream);
                        this.on_frame(frame)
                    }
                },
            };

            match step {
                Step::Continue => continue,
                Step::Return(poll) => return poll,
            }
        }
    }
}

/// How long a stream may stay silent before it is taken for broken: longer than a node
/// goes without a sign of life by a good margin, and never shorter than the operation
/// timeout, which a caller who waits that long for a node means to wait.
fn silence_limit(timings: crate::client::ClientTimings) -> Duration {
    timings
        .operation_timeout
        .max(WATCH_HEARTBEAT.saturating_mul(3))
}

#[cfg(test)]
mod tests;
