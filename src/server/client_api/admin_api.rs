//! Management of the members of a cluster: learners and voters. Forming a cluster
//! is its own file.
//!
//! Every management request is idempotent, so one whose reply was lost is simply sent
//! again.

use std::collections::BTreeMap;

use crate::id::NodeId;
use crate::protocol::AddLearnerRequest;
use crate::protocol::AdminReply;
use crate::protocol::ChangeVotersRequest;
use crate::protocol::LeaderHint;
use crate::protocol::NodeReply;
use crate::protocol::UnavailableReason;
use crate::server::client_api::admin_reply::refused_reply;
use crate::server::client_api::admin_reply::refused_write;
use crate::server::client_api::admin_reply::stopped;
use crate::server::client_api::api_context::ApiContext;
use crate::server::client_api::caught_up::CaughtUp;
use crate::server::client_api::forwarding::node_stopped;
use crate::server::client_api::members::Members;
use crate::server::client_api::reply::answered;
use crate::server::client_api::reply::decode;
use crate::server::client_api::reply::malformed;
use crate::server::client_api::reply::other_cluster;
use crate::server::client_api::step_refused::StepRefused;
use crate::server::client_api::voter_step::VoterStep;
use crate::server::client_api::voters_report::settled;
use crate::server::network::http;
use crate::server::network::http::Reply;
use crate::server::network::peer::Peer;
use crate::server::raft_types::ChangeMembers;
use crate::server::raft_types::TypeConfig;
use openraft::RaftMetrics;
use openraft::async_runtime::watch::WatchReceiver;
use openraft::errors::ChangeMembershipError;
use openraft::errors::ClientWriteError;
use openraft::errors::RaftError;
use openraft::errors::decompose::DecomposeResult;
use std::collections::BTreeSet;
use std::time::Duration;

/// How long adding a learner, or changing the voters, waits for a learner that is to
/// come to catch up with the leader: past that, it is a learner that is behind.
const CATCHING_UP: Duration = Duration::from_secs(10);

/// How often the leader is asked again: whether a learner caught up, whether a
/// membership entry committed, whether its report of the voters saw that.
const ASKED_AGAIN: Duration = Duration::from_millis(50);

/// How long a management request waits for a moment Raft refused it in, a membership
/// change still being committed or a leader that committed nothing yet, before the
/// refusal stands.
const COMMITTING: Duration = Duration::from_secs(2);

/// Add a voter as a learner. The call returns once the voter is one, as the cluster
/// committed it, and caught up with the leader, within [`CATCHING_UP`]: past that, it
/// is a learner that is behind.
pub(crate) async fn add_learner(context: &ApiContext, body: &[u8]) -> Reply {
    let request: AddLearnerRequest = match decode(body) {
        Ok(request) => request,
        Err(error) => return malformed(context.cluster, error),
    };
    if request.cluster != context.cluster {
        return other_cluster(context.cluster, request.cluster);
    }
    if let Err(error) = request.voter.check() {
        return refused_reply(
            context.cluster,
            AdminReply::MembershipRefused {
                reason: error.to_string(),
            },
        );
    }
    let voter = request.voter.node_id;
    let peer = Peer::from(request.voter);
    let deadline = tokio::time::Instant::now() + CATCHING_UP;

    // OpenRaft writes the membership that adds the learner and waits for the log to be
    // replicated to it, for as long as nobody stops it. A learner that is down, or
    // misaddressed, would keep this request for good: the wait is bounded.
    //
    // A call that comes while the cluster still commits a membership change, as one
    // does that is sent again after its reply was lost, is not refused for that: the
    // change is waited for, within the time of the call, and the request made again.
    let mut at_least = None;
    loop {
        // Nothing more is asked of Raft once the time is over. A call made then would
        // be cut at once, and leave an entry behind that nobody waits for.
        if tokio::time::Instant::now() >= deadline {
            break;
        }
        let again = match tokio::time::timeout_at(
            deadline,
            context.raft.add_learner(voter, peer.clone(), true),
        )
        .await
        {
            Ok(added) => match added.decompose() {
                Ok(Ok(response)) => {
                    at_least = Some(response.log_id);
                    false
                }
                Ok(Err(error)) if passing(&error) => true,
                Ok(Err(error)) => return refused_write(context.cluster, error),
                Err(error) => return stopped(context.cluster, error),
            },
            // The wait was cut. Nothing is known of the entry, and what the cluster
            // committed stands for it below.
            Err(_) => false,
        };
        if !again {
            break;
        }
        tokio::time::sleep(ASKED_AGAIN).await;
    }

    // OpenRaft waits for the replication of that entry and says of the outcome only in
    // its log. Whether the learner caught up is read here, from what the leader keeps
    // of each follower, until it is so or the time is over.
    //
    // A voter is a learner once the entry that makes it one is committed, which takes
    // a quorum of the voters. A leader that has none writes that entry and sees it
    // replicated to the learner, and it still committed nothing: a learner so is not
    // one yet, and cannot be made a voter. What the cluster committed is what counts.
    let this_voter = *context.raft.node_id();
    let mut metrics = context.raft.metrics();
    loop {
        {
            let metrics = metrics.borrow_and_update();
            if metrics.current_leader != Some(this_voter) {
                // Another node leads now, or none does: it is asked from there.
                let leader = leader_of(&metrics).map(|(node_id, peer)| LeaderHint {
                    node_id,
                    client_addr: peer.client_addr,
                });
                return http::json(&NodeReply::<AdminReply>::Forward {
                    cluster: context.cluster,
                    leader,
                });
            }
            let replicated = metrics
                .replication
                .as_ref()
                .and_then(|replication| replication.get(&voter))
                .copied()
                .flatten()
                .map(|log| log.index);
            // The least a learner that caught up replicated: the entry the committed
            // membership names, or the one OpenRaft answered, whichever is later. When
            // the wait was cut, only the first is known.
            let wanted = committed_member(&metrics, voter)
                .map(|committed| at_least.map_or(committed, |log| committed.max(log.index)));
            if replicated
                .zip(wanted)
                .is_some_and(|(replicated, wanted)| replicated >= wanted)
            {
                return answered(context.cluster, None, AdminReply::LearnerAdded { voter });
            }
        }
        if tokio::time::Instant::now() >= deadline {
            // Past the time, the voter is a learner that is behind. Unless the cluster
            // did not get that far: then it is no learner yet, and asking again is
            // what tells.
            let metrics = metrics.borrow_and_update();
            return if committed_member(&metrics, voter).is_some() {
                refused_reply(context.cluster, AdminReply::LearnerBehind { voter })
            } else {
                http::json(&NodeReply::<AdminReply>::Unavailable {
                    cluster: context.cluster,
                    reason: UnavailableReason::Timeout,
                })
            };
        }
        tokio::select! {
            _ = tokio::time::sleep(ASKED_AGAIN) => {}
            changed = metrics.changed() => {
                // The metrics end only with the task that drives Raft. A node that was
                // stopped says so; one that ended without a word, as after a panic,
                // is a failure to see to.
                if changed.is_err() {
                    match metrics.borrow_and_update().running_state {
                        Err(ref error) => {
                            node_stopped(
                                &RaftError::Fatal(error.clone()),
                                "while a learner was added",
                            );
                        }
                        Ok(()) => tracing::error!(
                            "the task that drives Raft ended without a word while a learner was added"
                        ),
                    }
                    return http::json(&NodeReply::<AdminReply>::Unavailable {
                        cluster: context.cluster,
                        reason: UnavailableReason::NotReady,
                    });
                }
            }
        }
    }
}

/// Whether the committed membership of the cluster holds `voter`, and from which log
/// entry on.
///
/// That is a learner that was added, and a voter just the same: one that was made a
/// voter since needs no adding, and asking for it again is answered as added.
fn committed_member(metrics: &RaftMetrics<TypeConfig>, voter: NodeId) -> Option<u64> {
    let committed = &metrics.committed_membership_config;
    committed
        .membership()
        .nodes()
        .any(|(node, _)| *node == voter)
        .then(|| committed.log_id().as_ref().map(|log| log.index))
        .flatten()
}

/// Where the node `metrics` knows of as the leader, with how it is reached.
fn leader_of(metrics: &RaftMetrics<TypeConfig>) -> Option<(NodeId, Peer)> {
    let leader = metrics.current_leader?;
    metrics
        .membership_config
        .membership()
        .nodes()
        .find(|(voter, _)| **voter == leader)
        .map(|(voter, peer)| (*voter, peer.clone()))
}

/// Replace the set of voters. A voter that is not a member yet has to be a learner,
/// and one that did not replicate what the cluster committed stays a learner.
///
/// The change is made one voter at a time, each as one entry that takes effect at once:
/// see [`Members::next_step`]. Each entry is seen to the end, for as long as it takes.
/// Should the call be given up halfway, the cluster is in an ordinary configuration
/// with part of the change made, and the call made again finishes it.
///
/// The voters are what the cluster committed: a call that comes while an entry of an
/// earlier call is still uncommitted waits for it, and does not report the change
/// made because the leader already appended it.
pub(crate) async fn change_voters(context: &ApiContext, body: &[u8]) -> Reply {
    let request: ChangeVotersRequest = match decode(body) {
        Ok(request) => request,
        Err(error) => return malformed(context.cluster, error),
    };
    if request.cluster != context.cluster {
        return other_cluster(context.cluster, request.cluster);
    }
    let wanted: BTreeSet<NodeId> = request.voters.into_iter().collect();
    if wanted.is_empty() {
        return refused_reply(
            context.cluster,
            AdminReply::MembershipRefused {
                reason: "no voter was given".into(),
            },
        );
    }

    // Whether the leader knows which voters are there. It does once an entry of this
    // call committed: every voter that acknowledged it is there.
    let mut fresh = false;
    // Since when a learner that is to come was first seen behind, if it was.
    let mut behind_since: Option<tokio::time::Instant> = None;
    loop {
        let step = match next_step(context, &wanted, fresh).await {
            Ok(Ok(Some(step))) => step,
            // The cluster is made of the voters asked for.
            Ok(Ok(None)) => break,
            Err(reply) => return reply,
            // A voter that should come is no member.
            Ok(Err(StepRefused::NotALearner(voter))) => {
                return refused_reply(context.cluster, AdminReply::NotALearner { voter });
            }
            // A learner that is to come did not replicate the entry that just
            // committed. It may be a moment behind it, or gone. It is waited for, as
            // adding a learner waits for it, before the change is refused.
            Ok(Err(StepRefused::LearnerBehind(voter))) => {
                let since = *behind_since.get_or_insert_with(tokio::time::Instant::now);
                if tokio::time::Instant::now() >= since + CATCHING_UP {
                    return refused_reply(context.cluster, AdminReply::LearnerBehind { voter });
                }
                tokio::time::sleep(ASKED_AGAIN).await;
                continue;
            }
        };
        behind_since = None;
        let change = match step {
            VoterStep::Add(voter) => ChangeMembers::AddVoterIds(BTreeSet::from([voter])),
            VoterStep::Remove(voter) => ChangeMembers::RemoveVoters(BTreeSet::from([voter])),
            // An entry that changes nothing: no node is added. It names no node in
            // particular, so it needs the leader in no configuration, and adds back
            // no node another call is taking out at the same time.
            VoterStep::Probe => ChangeMembers::AddNodes(BTreeMap::new()),
        };

        // A call that comes while the cluster still commits a membership change, as
        // one does that is sent again after its reply was lost, is not refused for
        // that: the moment is waited for, briefly, and the request made again. The
        // time bounds the waiting for the moment, and nothing else: an entry that is
        // accepted is seen to the end. Whether this node still leads is read before
        // every step, and not here: Raft answers a leader that does not any more.
        let by = tokio::time::Instant::now() + COMMITTING;
        loop {
            // Nothing more is asked of Raft once the time is over.
            if tokio::time::Instant::now() >= by {
                return refused_reply(
                    context.cluster,
                    AdminReply::MembershipRefused {
                        reason: "the cluster took no membership change in time: one is \
                                 still committing, or its leader committed nothing yet"
                            .into(),
                    },
                );
            }
            let changed = context.raft.change_membership(change.clone(), false).await;
            match changed.decompose() {
                Ok(Ok(_)) => break,
                Ok(Err(error)) if passing(&error) => {}
                Ok(Err(error)) => return refused_write(context.cluster, error),
                Err(error) => return stopped(context.cluster, error),
            }
            tokio::time::sleep(ASKED_AGAIN).await;
        }
        fresh = true;
    }
    answered(
        context.cluster,
        None,
        AdminReply::VotersChanged {
            voters: wanted.into_iter().collect(),
        },
    )
}

/// The one step to make next for the voters to be `wanted`, read from what this node
/// committed of the membership and heard of the voters. `Err` is the reply to give
/// instead: this node does not lead, or its state cannot be read. A wanted voter that
/// is no member, or one that did not catch up, refuses the step.
///
/// A membership entry that is committed not yet is waited for: the voters are what the
/// cluster committed, not what its leader appended. So is a report of the voters that
/// did not see that entry commit: the report is what the next step is decided on.
async fn next_step(
    context: &ApiContext,
    wanted: &BTreeSet<NodeId>,
    fresh: bool,
) -> Result<Result<Option<VoterStep>, StepRefused>, Reply> {
    let this_voter = *context.raft.node_id();
    loop {
        let (caught_up, reported) = {
            let mut metrics = context.raft.metrics();
            let metrics = metrics.borrow_and_update();
            if metrics.current_leader != Some(this_voter) {
                // Another node leads now, or none does: it is asked from there.
                let leader = leader_of(&metrics).map(|(node_id, peer)| LeaderHint {
                    node_id,
                    client_addr: peer.client_addr,
                });
                return Err(http::json(&NodeReply::<AdminReply>::Forward {
                    cluster: context.cluster,
                    leader,
                }));
            }
            // Which membership the report saw committed.
            let reported = *metrics.committed_membership_config.log_id();
            (
                CaughtUp::of(
                    metrics.cluster_committed,
                    metrics.replication.as_ref(),
                    this_voter,
                ),
                reported,
            )
        };
        let read = context
            .raft
            .with_raft_state(|state| {
                let state = &state.membership_state;
                let committed = state.committed();
                let in_flight = committed.log_id() != state.effective().log_id();
                let membership = committed.membership();
                let members = Members {
                    voters: membership.voter_ids().collect(),
                    known: membership.nodes().map(|(node, _)| *node).collect(),
                };
                (members, in_flight, *committed.log_id())
            })
            .await;
        let (members, in_flight, committed) = match read {
            Ok(read) => read,
            Err(error) => return Err(stopped(context.cluster, RaftError::Fatal(error))),
        };
        if settled(reported, committed, in_flight) {
            return Ok(members.next_step(wanted, this_voter, &caught_up, fresh));
        }
        // An entry of an earlier call is still uncommitted. It is waited for, as the
        // call that wrote it waits for it.
        //
        // Or the report of the voters is from before the last membership entry
        // committed. Raft writes it one turn of its core after it answered that the
        // entry committed, and on a runtime of several threads this may run in
        // between: the report is then the one of before the probe, says of no voter
        // whether it acknowledged that entry, and a voter that is gone would be taken
        // for there. It is waited for too: a report that saw the entry commit names
        // the same committed membership as the state does.
        tokio::time::sleep(ASKED_AGAIN).await;
    }
}

/// Whether a write Raft refused says the moment was wrong and nothing was written: the
/// cluster is still committing a membership change, or a leader that just took over has
/// committed nothing of its own yet.
fn passing(error: &ClientWriteError<TypeConfig>) -> bool {
    matches!(
        error,
        ClientWriteError::ChangeMembershipError(
            ChangeMembershipError::InProgress(_) | ChangeMembershipError::UncommittedLeaderLog(_)
        )
    )
}
