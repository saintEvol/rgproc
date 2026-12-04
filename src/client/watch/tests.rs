//! The tests of the watch: the story of streams, told as they would tell it.

use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;

use crate::client::attempt_failure::AttemptFailure;
use crate::client::transport::Transport;
use crate::client::watch_event::WatchEvent;
use crate::client::watch_step::Step;
use crate::client::{ClientError, ClientTimings};
use crate::id::{ClusterId, NodeId, Revision};
use crate::protocol::{Interrupt, LeaderHint, Refusal, UnavailableReason, WatchFrame};
use crate::resource::ResourceName;
use tokio::time::Instant;

use super::Watch;

/// A watch with two seeds, an operation timeout of a second, and the frames and
/// failures a test feeds it. Nothing is sent anywhere: the story is told as the
/// stream would tell it.
struct Story {
    watch: Watch,
    /// The cluster the watch is of.
    home: ClusterId,
    /// Another cluster, whose nodes the watch may meet.
    elsewhere: ClusterId,
}

/// What a step came to, for a test to look at: the end of the watch, if it ended.
#[derive(Debug)]
enum Came {
    WentOn,
    Ended(Option<Result<WatchEvent, ClientError>>),
}

impl From<Step> for Came {
    fn from(step: Step) -> Self {
        match step {
            Step::Continue => Self::WentOn,
            Step::Return(Poll::Ready(Some(result))) => Self::Ended(Some(result)),
            Step::Return(Poll::Ready(None)) | Step::Return(Poll::Pending) => Self::Ended(None),
        }
    }
}

impl Story {
    fn new() -> Self {
        let timings = ClientTimings {
            attempt_timeout: Duration::from_millis(500),
            operation_timeout: Duration::from_secs(1),
            retry_pause: Duration::from_millis(50),
        };
        let transport = Arc::new(Transport::new(
            reqwest::Client::new(),
            ClusterId::mint(),
            vec!["one:1".to_owned(), "two:2".to_owned()],
            timings,
        ));
        let home = transport.cluster;
        Self {
            watch: Watch::new(
                transport,
                ResourceName::parse("example.archive.writer").expect("a valid name"),
            ),
            home,
            elsewhere: ClusterId::mint(),
        }
    }

    fn frame(&mut self, frame: WatchFrame) -> Came {
        self.watch.on_frame(frame).into()
    }

    /// The first view arrives, and the caller is given it.
    fn snapshot(&mut self) {
        self.frame(WatchFrame::Snapshot {
            cluster: self.home,
            revision: Revision::new(1),
            name: None,
        });
        let given = self.events();
        assert!(
            matches!(given.as_slice(), [WatchEvent::Snapshot { .. }]),
            "the caller gets the view and nothing else, got {given:?}"
        );
    }

    fn keep_alive(&mut self) {
        self.frame(WatchFrame::KeepAlive { cluster: self.home });
    }

    fn interrupted(&mut self, reason: Interrupt) {
        self.frame(WatchFrame::Interrupted {
            cluster: self.home,
            reason,
        });
    }

    fn unavailable(&mut self, reason: UnavailableReason) {
        self.frame(WatchFrame::Unavailable {
            cluster: self.home,
            reason,
        });
    }

    /// The node forwards the stream, to a leader if `leader` is true.
    fn forward(&mut self, leader: bool) {
        self.frame(WatchFrame::Forward {
            cluster: self.home,
            leader: leader.then(|| LeaderHint {
                node_id: NodeId::new(9),
                client_addr: "nine:9".to_owned(),
            }),
        });
    }

    /// A node of another cluster refuses the watch.
    fn elsewhere(&mut self) -> Came {
        self.refused_by(self.elsewhere)
    }

    /// A node of the cluster `served`, which is not the one watched, refuses the
    /// watch.
    fn refused_by(&mut self, served: ClusterId) -> Came {
        self.frame(WatchFrame::Refused {
            cluster: served,
            reason: Refusal::ClusterMismatch { served },
        })
    }

    /// The stream that is open breaks.
    fn broke(&mut self) {
        self.watch.stream_broke();
    }

    /// The stream that is open ends cleanly.
    fn ended(&mut self) {
        self.watch.stream_ended();
    }

    /// A connection failed: the node was not reached.
    fn unreachable(&mut self) -> Came {
        self.watch
            .connect_failed(AttemptFailure::NotSent("refused".to_owned()))
            .into()
    }

    /// A connection failed after the request may have reached the node.
    fn timed_out(&mut self) -> Came {
        self.watch
            .connect_failed(AttemptFailure::MaybeSent("timed out".to_owned()))
            .into()
    }

    /// What the watch ends with once the time for a view ran out.
    fn expired(&mut self) -> ClientError {
        match Came::from(self.watch.expired()) {
            Came::Ended(Some(Err(error))) => error,
            other => panic!("the time running out did not end the watch: {other:?}"),
        }
    }

    /// The events the watch has for the caller so far.
    fn events(&mut self) -> Vec<WatchEvent> {
        self.watch.ready.drain(..).collect()
    }

    fn mismatch(&self) -> ClientError {
        ClientError::ClusterMismatch {
            expected: self.home,
            served: self.elsewhere,
        }
    }
}

fn unavailable(reason: UnavailableReason) -> ClientError {
    ClientError::Unavailable(reason)
}

#[tokio::test]
async fn before_any_view_every_seed_of_another_cluster_ends_the_watch_with_the_first_one() {
    let mut story = Story::new();

    // The first seed is of another cluster: the next one is asked.
    let first = ClusterId::mint();
    assert!(matches!(story.refused_by(first), Came::WentOn));
    // The second is of another cluster again, a different one: that is the answer,
    // at once and without waiting for the time for a view. It names the first
    // cluster met, as it does when the time runs out.
    let told = match story.elsewhere() {
        Came::Ended(Some(Err(error))) => error,
        other => panic!("the watch did not end, got {other:?}"),
    };
    assert_ne!(story.elsewhere, first);
    assert_eq!(
        told,
        ClientError::ClusterMismatch {
            expected: story.home,
            served: first,
        }
    );
}

#[tokio::test]
async fn a_view_then_heartbeats_then_a_break_is_judged_on_the_gap_alone() {
    let mut story = Story::new();
    story.snapshot();
    story.keep_alive();
    story.keep_alive();
    story.broke();

    // The interruption is delivered once, and the time without a view counts from
    // the break: breaking again before a view came does not extend it.
    let deadline = story.watch.deadline;
    assert!(deadline.is_some());
    story.broke();
    assert_eq!(story.watch.deadline, deadline);
    assert_eq!(
        story.events(),
        vec![WatchEvent::Interrupted(Interrupt::Disconnected)]
    );

    // In the gap only a node of another cluster is reached. That is what the
    // caller hears: the heartbeats before the gap say nothing of the gap.
    story.elsewhere();
    assert!(matches!(story.unreachable(), Came::WentOn));
    assert_eq!(story.expired(), story.mismatch());
}

#[tokio::test]
async fn a_view_then_an_interruption_frame_then_the_end_of_the_stream_interrupts_once() {
    let mut story = Story::new();
    story.snapshot();
    story.keep_alive();
    story.interrupted(Interrupt::LeadershipChanged);
    story.ended();
    assert_eq!(
        story.events(),
        vec![WatchEvent::Interrupted(Interrupt::LeadershipChanged)]
    );
    story.elsewhere();
    story.unreachable();
    assert_eq!(story.expired(), story.mismatch());
}

#[tokio::test]
async fn an_answer_of_the_cluster_in_the_gap_counts_over_another_cluster_met_later() {
    let mut story = Story::new();
    story.snapshot();
    story.broke();

    // The next stream is of the cluster and says it has no view. The stream
    // carried none, so it ends no gap; its answer counts in the one open.
    story.unavailable(UnavailableReason::NoQuorum);
    story.ended();
    story.elsewhere();
    story.unreachable();
    assert_eq!(story.expired(), unavailable(UnavailableReason::NoQuorum));

    // A stream of the cluster that forwards is an answer too. With no leader to
    // name, that is the reason at the end; with one, the hint is followed and the
    // last failure says why it came to nothing.
    let mut story = Story::new();
    story.snapshot();
    story.broke();
    story.forward(false);
    story.ended();
    story.elsewhere();
    story.unreachable();
    assert_eq!(story.expired(), unavailable(UnavailableReason::NoLeader));
    let mut story = Story::new();
    story.snapshot();
    story.broke();
    story.forward(true);
    story.ended();
    story.elsewhere();
    story.unreachable();
    assert_eq!(story.expired(), unavailable(UnavailableReason::Unreachable));
}

#[tokio::test]
async fn a_stream_that_ends_unannounced_opens_a_gap_that_is_judged_on_its_own() {
    let mut story = Story::new();
    story.snapshot();
    story.keep_alive();

    // The node that served the view says it has no view any more and ends the
    // stream. No interruption is announced yet; the gap begins all the same, and
    // the time without a view counts from here.
    story.unavailable(UnavailableReason::NotReady);
    story.ended();
    assert!(story.events().is_empty());
    assert!(story.watch.deadline.is_some());

    // Only another cluster is reached in the gap: that is what the caller hears.
    story.elsewhere();
    story.unreachable();
    assert_eq!(story.expired(), story.mismatch());
}

#[tokio::test]
async fn a_stream_that_ends_before_any_view_opens_no_gap() {
    let mut story = Story::new();

    // A node of the cluster says it has no view and ends the stream. No view was
    // served, so none is missed: no gap opens, and the answer is not forgotten
    // with a gap.
    story.unavailable(UnavailableReason::NotReady);
    story.ended();
    assert!(story.events().is_empty());

    // Another cluster is met after it. What the node of the cluster said stands,
    // as it does once a view was served.
    story.elsewhere();
    story.unreachable();
    assert_eq!(story.expired(), unavailable(UnavailableReason::NotReady));
}

#[tokio::test]
async fn a_stream_without_a_view_that_ends_in_a_gap_opens_no_second_one() {
    let mut story = Story::new();
    story.snapshot();

    // The stream that served the view says it has no view any more and ends: a
    // gap begins, unannounced, and the time without a view counts from here.
    story.unavailable(UnavailableReason::NotReady);
    story.ended();
    let deadline = story.watch.deadline;
    assert!(deadline.is_some());

    // The next stream is of the cluster and carries no view: it says it has no
    // quorum, and ends. It is in the gap, and opens none: what it said counts in
    // the one open, and the time still counts from where that one began.
    story.unavailable(UnavailableReason::NoQuorum);
    story.ended();
    assert_eq!(story.watch.deadline, deadline);
    story.elsewhere();
    story.unreachable();
    assert_eq!(story.expired(), unavailable(UnavailableReason::NoQuorum));
}

#[tokio::test]
async fn an_answer_after_an_announced_interruption_is_not_forgotten_when_the_stream_ends() {
    let mut story = Story::new();
    story.snapshot();
    story.keep_alive();

    // The node fell behind and says so; then its new snapshot fails and it ends
    // the stream. The answer it gave after announcing the gap counts in it.
    story.interrupted(Interrupt::FellBehind);
    story.unavailable(UnavailableReason::NoQuorum);
    story.ended();
    assert_eq!(
        story.events(),
        vec![WatchEvent::Interrupted(Interrupt::FellBehind)]
    );
    story.elsewhere();
    story.unreachable();
    assert_eq!(story.expired(), unavailable(UnavailableReason::NoQuorum));
}

#[tokio::test]
async fn the_reason_at_the_end_is_a_nodes_own_and_else_the_last_failures() {
    // Without a view and without an answer: the last failure.
    let mut story = Story::new();
    story.timed_out();
    story.unreachable();
    assert_eq!(story.expired(), unavailable(UnavailableReason::Unreachable));
    let mut story = Story::new();
    story.unreachable();
    story.timed_out();
    assert_eq!(story.expired(), unavailable(UnavailableReason::Timeout));

    // What a node of the cluster said of itself stands over a later failure.
    let mut story = Story::new();
    story.snapshot();
    story.broke();
    story.unavailable(UnavailableReason::NoQuorum);
    story.ended();
    story.unreachable();
    assert_eq!(story.expired(), unavailable(UnavailableReason::NoQuorum));
}

#[tokio::test]
async fn a_node_of_the_cluster_that_answered_in_a_gap_keeps_the_watch_from_blaming_another() {
    let mut story = Story::new();
    story.snapshot();
    story.broke();

    // In the gap a node of the cluster says it has no quorum, and ends its
    // stream. That is an answer of the cluster, though the stream carried no
    // view.
    story.unavailable(UnavailableReason::NoQuorum);
    story.ended();

    // Then every seed in a row is of another cluster. That does not end the watch
    // at once: a node of the cluster answered since the gap began, and what it
    // said stands. The time for a view runs out with it.
    assert!(matches!(story.elsewhere(), Came::WentOn));
    assert!(matches!(story.elsewhere(), Came::WentOn));
    story.unreachable();
    assert_eq!(story.expired(), unavailable(UnavailableReason::NoQuorum));
}

#[tokio::test]
async fn a_failed_attempt_past_the_time_for_a_view_ends_the_watch_at_once() {
    let mut story = Story::new();
    story.watch.deadline = Some(Instant::now() - Duration::from_secs(1));
    match story.unreachable() {
        Came::Ended(Some(Err(error))) => {
            assert_eq!(error, unavailable(UnavailableReason::Unreachable))
        }
        other => panic!("the watch went on past the time for a view: {other:?}"),
    }
}

#[tokio::test]
async fn a_node_that_was_reached_and_fell_silent_is_what_the_watch_says_at_the_end() {
    let mut story = Story::new();
    story.snapshot();
    story.broke();

    // The node that served the view is not reached any more: that is the last
    // connection that failed, for now.
    story.unreachable();
    let _ = story.events();

    // Another node of the cluster is reached, serves the view again, and its stream
    // breaks. That is what came to nothing last, and not the connection refused
    // before it.
    story.snapshot();
    story.keep_alive();
    story.broke();
    let _ = story.events();
    assert_eq!(story.expired(), unavailable(UnavailableReason::Timeout));
}
