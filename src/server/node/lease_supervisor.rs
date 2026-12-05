//! The lease observation of the leader.
//!
//! The leader keeps a local monotonic timer for every session. It starts when the
//! leader sees an `Open` or an effective renew applied. When the timer runs out, the
//! leader proposes to reclaim the session. The state machine applies that proposal only
//! if the session still sits at the renew revision the leader saw.
//!
//! A leader that inherits sessions gives each a full window once it leads and has
//! applied the first entry of its leadership. A leadership change therefore delays a
//! reclaim and never moves it earlier. The same is done when the leader missed applies:
//! what it kept may be behind the state. A node that does not lead watches nothing.

use std::collections::BTreeMap;

use openraft::RaftMetrics;
use openraft::async_runtime::watch::WatchReceiver;
use openraft::errors::Fatal;
use openraft::vote::RaftLeaderId;
use tokio::sync::broadcast;
use tokio::task::JoinHandle;
use tokio::time::Instant;

use crate::id::NodeId;
use crate::id::Revision;
use crate::id::SessionId;
use crate::server::client_api::forwarding::node_stopped;
use crate::server::raft_types::Raft;
use crate::server::raft_types::RaftError;
use crate::server::raft_types::TypeConfig;
use crate::server::raft_types::Vote;
use crate::server::state_machine::Effect;
use crate::server::state_machine::LeasePolicy;

use super::lease_table::LeaseTable;
use super::reclaim::Reclaim;

/// Start observing leases for `raft`. The task ends when the Raft node stops.
pub(crate) fn spawn(raft: Raft) -> JoinHandle<()> {
    tokio::spawn(async move {
        if let Err(error) = run(raft).await {
            node_stopped(&RaftError::Fatal(error), "while the leases were read");
        }
    })
}

async fn run(raft: Raft) -> Result<(), Fatal<TypeConfig>> {
    let this_voter = *raft.node_id();
    let mut changes = raft
        .with_state_machine(|store| Box::pin(async move { store.subscribe() }))
        .await?;
    let mut metrics = raft.metrics();
    let mut leases = LeaseTable::default();
    let mut leadership = None;
    let mut policy = None;

    loop {
        let leads_now = {
            let reported = metrics.borrow_and_update();
            if reported.running_state.is_err() {
                return Ok(());
            }
            applied_leadership(&reported, &this_voter)
        };
        let leading = leads_now.is_some();
        if leads_now != leadership {
            leadership = leads_now;
            policy = if leading {
                resync(&raft, &mut leases).await?
            } else {
                leases.clear();
                None
            };
        }

        let wake = leases.next_deadline();
        tokio::select! {
            biased;
            _ = sleep_until(wake), if wake.is_some() => {
                if let Some(policy) = policy {
                    reclaim_expired(&raft, &mut leases, policy).await;
                }
            }
            changed = metrics.changed() => {
                // The metrics end only with the task that drives Raft, and with it
                // this one: coming back to a closed line would only spin.
                if changed.is_err() {
                    return Ok(());
                }
            }
            applied = changes.recv() => match applied {
                Ok(applied) => {
                    for effect in &applied.effects {
                        match effect {
                            Effect::ClusterConfigured { .. } if leading => {
                                policy = resync(&raft, &mut leases).await?;
                            }
                            // Only a leader counts. A window a follower started would
                            // end its inherited session earlier than a full one.
                            Effect::LeaseObserved { session, revision } => {
                                if let Some(policy) = policy
                                    && leading
                                {
                                    leases.observe(
                                        *session,
                                        *revision,
                                        Instant::now() + policy.observe_window(),
                                    );
                                }
                            }
                            Effect::SessionRemoved { session } => leases.forget(session),
                            Effect::ClusterConfigured { .. }
                            | Effect::SessionChanged { .. }
                            | Effect::NameChanged { .. }
                            | Effect::PermissionsChanged => {}
                        }
                    }
                }
                // An observation was missed. What is kept may be behind the state: a
                // session renewed in the gap, or ended there. It is taken from the
                // state whole, each session with a full window, which is never shorter
                // than the one it is entitled to. By a leader only: a node that does
                // not lead watches nothing, and its table is empty to stay so.
                Err(broadcast::error::RecvError::Lagged(_)) => {
                    if leading {
                        policy = resync(&raft, &mut leases).await?;
                    }
                }
                Err(broadcast::error::RecvError::Closed) => return Ok(()),
            }
        }
    }
}

/// The leadership in which the node already applied its first entry.
///
/// The first entry of a leadership is the blank one the leader writes. Once it is
/// applied, everything that was committed before this leadership is applied too.
fn applied_leadership(metrics: &RaftMetrics<TypeConfig>, this: &NodeId) -> Option<Vote> {
    let is_leader = metrics.current_leader.as_ref() == Some(this) && metrics.vote.is_committed();
    let applied_own_first = match &metrics.last_applied {
        Some(applied) => applied.committed_leader_id() == &metrics.vote.leader_id().to_committed(),
        None => false,
    };
    (is_leader && applied_own_first).then_some(metrics.vote)
}

/// Watch every session the state holds, each with a full window from now.
///
/// Read the policy with the sessions. A learner may have installed them from a
/// snapshot and never applied the original cluster configuration entry.
async fn resync(
    raft: &Raft,
    leases: &mut LeaseTable,
) -> Result<Option<LeasePolicy>, Fatal<TypeConfig>> {
    let (policy, sessions) = raft
        .with_state_machine(|store| {
            Box::pin(async move {
                let state = store.state();
                let sessions: BTreeMap<SessionId, Revision> = state
                    .sessions()
                    .map(|session| (session.session, session.renew_revision))
                    .collect();
                (state.lease_policy(), sessions)
            })
        })
        .await?;
    if let Some(policy) = policy {
        leases.replace(sessions, Instant::now() + policy.observe_window());
    }
    Ok(policy)
}

/// Propose to reclaim every session whose window ran out.
///
/// A proposal waits for its answer no longer than a window. One that is not answered
/// leaves its session watched as it was: the proposal is conditional, so committing
/// late is harmless, and one failed attempt must not lose a reclaim. One the directory
/// did not let hit was decided: the session moved, or ended, since it was watched,
/// and what was watched is dropped for the effects of that move, published no later
/// than the step that sends the answer and still to be consumed here.
async fn reclaim_expired(raft: &Raft, leases: &mut LeaseTable, policy: LeasePolicy) {
    let now = Instant::now();
    for (session, lease) in leases.expired(now) {
        let answer = tokio::time::timeout(
            policy.observe_window(),
            raft.client_write(lease.reclaim(session)),
        )
        .await;
        let retry_at = Instant::now() + policy.renew_interval();
        match Reclaim::of(&answer) {
            Reclaim::Expired => tracing::info!(%session, "reclaimed an idle session"),
            reclaim => leases.after_reclaim(session, lease, reclaim, retry_at),
        }
    }
}

/// Sleep until `deadline`, or forever when there is none.
async fn sleep_until(deadline: Option<Instant>) {
    match deadline {
        Some(deadline) => tokio::time::sleep_until(deadline).await,
        None => std::future::pending().await,
    }
}
