//! Watching one name: a snapshot after an authoritative read, then a snapshot after
//! every change of the name.
//!
//! The producer subscribes to the applies of the node before it takes the first
//! snapshot, so that no change in between is lost. A producer that fell behind says so
//! and takes a new authoritative snapshot. When the node stops leading, the stream ends
//! and the caller reconnects to the new leader.

use std::convert::Infallible;
use std::pin::Pin;

use bytes::Bytes;
use http_body_util::BodyExt;
use http_body_util::StreamBody;
use hyper::Response;
use hyper::body::Frame;
use hyper::header;
use hyper::header::HeaderValue;
use openraft::async_runtime::watch::WatchReceiver;
use tokio::sync::broadcast;
use tokio::sync::mpsc;
use tokio::time::Instant;
use tokio::time::Sleep;

use crate::id::ClusterId;
use crate::id::Revision;
use crate::protocol::Interrupt;
use crate::protocol::Refusal;
use crate::protocol::UnavailableReason;
use crate::protocol::WATCH_HEARTBEAT;
use crate::protocol::WatchFrame;
use crate::protocol::WatchRequest;
use crate::resource::ResourceName;
use crate::server::applied_changes::AppliedChanges;
use crate::server::client_api::api_context::ApiContext;
use openraft::errors::RaftError;

use crate::server::client_api::forwarding::Barrier;
use crate::server::client_api::forwarding::node_stopped;
use crate::server::client_api::forwarding::read_barrier;
use crate::server::client_api::reply::decode;
use crate::server::network::http;
use crate::server::network::http::Reply;
use crate::server::state_machine::Effect;

/// How many frames may wait for a slow consumer before its producer waits too.
const FRAME_BUFFER: usize = 64;

/// Serve the watch of one name as a stream of JSON lines.
///
/// A watch the node refuses is a stream of one frame, which says which cluster the node
/// serves. A caller that reads a stream has to learn from its frames that it reached
/// another cluster: a reply that is no frame leaves it trying the node over and over.
pub(crate) async fn watch(context: &ApiContext, body: &[u8]) -> Reply {
    tracing::debug!(target: "rgproc::lookup_counts", "directory_request=watch");
    let refused = |reason| {
        http::line(&WatchFrame::Refused {
            cluster: context.cluster,
            reason,
        })
    };
    let request: WatchRequest = match decode(body) {
        Ok(request) => request,
        Err(error) => {
            tracing::debug!(%error, "a request body could not be understood");
            return refused(Refusal::Malformed);
        }
    };
    if request.cluster != context.cluster {
        tracing::warn!(
            named = %request.cluster,
            served = %context.cluster,
            "a watch named another cluster"
        );
        return refused(Refusal::ClusterMismatch {
            served: context.cluster,
        });
    }

    let (frames, pending) = mpsc::channel::<Bytes>(FRAME_BUFFER);
    tokio::spawn(produce(context.clone(), request, frames));

    // The lines end with the producer. A caller that went away drops the receiver, and
    // the next frame the producer sends fails, which ends the producer.
    let lines = futures::stream::unfold(pending, |mut pending| async move {
        pending
            .recv()
            .await
            .map(|frame| (Ok::<_, Infallible>(Frame::data(frame)), pending))
    });
    let mut response = Response::new(StreamBody::new(lines).boxed_unsync());
    response
        .headers_mut()
        .insert(header::CONTENT_TYPE, HeaderValue::from_static(http::NDJSON));
    response
}

/// The state of one watch stream while it runs.
struct Watcher {
    context: ApiContext,
    name: ResourceName,
    /// Where the frames go. A send that fails means the caller is gone.
    frames: mpsc::Sender<Bytes>,
    /// The applies of the node.
    changes: broadcast::Receiver<AppliedChanges>,
    /// The log position of the last view that was sent.
    delivered: Revision,
    /// Ends once nothing was sent for a heartbeat. Every frame sent starts it over.
    quiet: Pin<Box<Sleep>>,
}

impl Watcher {
    /// Send one frame. `false` when the caller is gone.
    ///
    /// Whatever went out says the node is there, so the wait for a sign of life starts over.
    async fn emit<T: serde::Serialize>(&mut self, frame: T) -> bool {
        if !send(&self.frames, frame).await {
            return false;
        }
        self.quiet.as_mut().reset(Instant::now() + WATCH_HEARTBEAT);
        true
    }
}

/// Produce the frames of one watch until the caller is gone or the view was interrupted.
async fn produce(context: ApiContext, request: WatchRequest, frames: mpsc::Sender<Bytes>) {
    // Both are taken before the first snapshot: a change that lands while it is read is
    // still reported, and a leadership that changes there is still seen.
    let subscription = context
        .raft
        .with_state_machine(|store| Box::pin(async move { store.subscribe() }))
        .await;
    let changes = match subscription {
        Ok(changes) => changes,
        Err(error) => {
            node_stopped(&RaftError::Fatal(error), "before a watch could subscribe");
            send(&frames, gone(context.cluster)).await;
            return;
        }
    };
    let this_voter = *context.raft.node_id();
    let mut leadership = context.raft.metrics();
    let cluster = context.cluster;
    let mut watcher = Watcher {
        context,
        name: request.name,
        frames,
        changes,
        delivered: Revision::BEFORE_ANY,
        quiet: Box::pin(tokio::time::sleep(WATCH_HEARTBEAT)),
    };

    // The first view is an authoritative snapshot.
    if !watcher.snapshot().await {
        return;
    }

    loop {
        tokio::select! {
            // The caller is gone: nothing is produced for it any longer.
            _ = watcher.frames.closed() => return,
            // Nothing was sent for a while. The caller hears that the node is there all
            // the same: to it, a stream that stays silent is a line that went dead.
            _ = &mut watcher.quiet => {
                if !watcher.emit(WatchFrame::KeepAlive { cluster }).await {
                    return;
                }
            }
            changed = leadership.changed() => {
                // The metrics end only with the node, which interrupts the view as well.
                let still_leading = changed.is_ok()
                    && leadership
                        .borrow_and_update()
                        .current_leader
                        .as_ref()
                        .is_some_and(|leader| leader == &this_voter);
                if !still_leading {
                    watcher.emit(interrupted(cluster, Interrupt::LeadershipChanged)).await;
                    return;
                }
            }
            applied = watcher.changes.recv() => match applied {
                Ok(applied) => {
                    if !watcher.changed(&applied).await {
                        return;
                    }
                }
                // The producer missed changes: the view is rebuilt from a new snapshot.
                Err(broadcast::error::RecvError::Lagged(_)) => {
                    if !watcher.emit(interrupted(cluster, Interrupt::FellBehind)).await {
                        return;
                    }
                    if !watcher.snapshot().await {
                        return;
                    }
                }
                Err(broadcast::error::RecvError::Closed) => {
                    watcher.emit(gone(cluster)).await;
                    return;
                }
            },
        }
    }
}

impl Watcher {
    /// Take an authoritative snapshot and send it. `false` when the stream ended.
    async fn snapshot(&mut self) -> bool {
        match read_barrier(&self.context.raft).await {
            Barrier::Confirmed => {}
            Barrier::Forward(leader) => {
                self.emit(WatchFrame::Forward {
                    cluster: self.context.cluster,
                    leader,
                })
                .await;
                return false;
            }
            Barrier::Unavailable(reason) => {
                self.emit(WatchFrame::Unavailable {
                    cluster: self.context.cluster,
                    reason,
                })
                .await;
                return false;
            }
        }
        // A change that was applied between the barrier and this read is reported next.
        let name = self.name.clone();
        let read = self
            .context
            .raft
            .with_state_machine(|store| {
                Box::pin(async move {
                    let state = store.state();
                    (state.revision(), state.inspect(&name))
                })
            })
            .await;
        let (revision, view) = match read {
            Ok(read) => read,
            Err(error) => {
                node_stopped(&RaftError::Fatal(error), "while a watch read its state");
                send(&self.frames, gone(self.context.cluster)).await;
                return false;
            }
        };
        // Buffered changes at or below the snapshot say nothing the caller does not have.
        self.delivered = revision.unwrap_or(Revision::BEFORE_ANY);
        self.emit(WatchFrame::Snapshot {
            cluster: self.context.cluster,
            revision: self.delivered,
            name: view,
        })
        .await
    }

    /// Send the change of an applied batch, if it concerns the name and is new.
    ///
    /// `false` when the stream ended.
    async fn changed(&mut self, applied: &AppliedChanges) -> bool {
        let Some(position) = applied.position() else {
            return true;
        };
        let touches = applied
            .effects
            .iter()
            .any(|effect| matches!(effect, Effect::NameChanged { name } if *name == self.name));
        // A batch buffered since before the snapshot was already delivered by it.
        if !touches || position <= self.delivered.get() {
            return true;
        }
        let name = self.name.clone();
        let read = self
            .context
            .raft
            .with_state_machine(|store| {
                Box::pin(async move {
                    let state = store.state();
                    (state.revision(), state.inspect(&name))
                })
            })
            .await;
        let (revision, view) = match read {
            Ok(view) => view,
            Err(error) => {
                node_stopped(&RaftError::Fatal(error), "while a watch read its state");
                send(&self.frames, gone(self.context.cluster)).await;
                return false;
            }
        };
        // The state machine may already have applied more entries than the
        // notification. Publish the revision of the view we actually read.
        let Some(revision) = revision.filter(|revision| *revision > self.delivered) else {
            return true;
        };
        self.delivered = revision;
        self.emit(WatchFrame::Changed {
            cluster: self.context.cluster,
            revision: self.delivered,
            name: view,
        })
        .await
    }
}

/// Send one frame as a line. `false` when the caller is gone.
async fn send<T: serde::Serialize>(frames: &mpsc::Sender<Bytes>, frame: T) -> bool {
    let Ok(mut line) = serde_json::to_vec(&frame) else {
        return false;
    };
    line.push(b'\n');
    frames.send(Bytes::from(line)).await.is_ok()
}

fn interrupted(cluster: ClusterId, reason: Interrupt) -> WatchFrame {
    WatchFrame::Interrupted { cluster, reason }
}

/// The frame that ends a stream of a node that stopped.
fn gone(cluster: ClusterId) -> WatchFrame {
    WatchFrame::Unavailable {
        cluster,
        reason: UnavailableReason::NotReady,
    }
}
