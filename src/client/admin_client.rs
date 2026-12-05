//! Management requests: bootstrap, learners and voters. They need the `admin`
//! capability.

use std::time::Duration;

use serde::Serialize;
use tokio::time::Instant;

use crate::client::ExchangeOutcome;
use crate::client::SharedTransport;
use crate::client::admin_error::AdminError;
use crate::client::exchange::exchange;
use crate::client::exchange::exchange_attempts;
use crate::client::principal_permissions::PrincipalPermissions;
use crate::id::ClusterId;
use crate::id::NodeId;
use crate::id::Principal;
use crate::id::Revision;
use crate::protocol::AddLearnerRequest;
use crate::protocol::AdminReply;
use crate::protocol::BootstrapRequest;
use crate::protocol::ChangeVotersRequest;
use crate::protocol::ClaimPermissionsRequest;
use crate::protocol::PATH_BOOTSTRAP;
use crate::protocol::PATH_LEARNERS;
use crate::protocol::PATH_PERMISSIONS;
use crate::protocol::PATH_VOTERS;
use crate::protocol::VoterEndpoint;
use crate::resource::Claim;
use crate::server::state_machine::LeasePolicy;

/// How long one attempt waits for a request a node works on for long before it
/// answers.
///
/// A node gives a learner ten seconds to catch up with it before it answers. A change
/// of the voters is made one voter at a time, each entry waiting for the cluster to
/// commit it. The client's usual attempt is cut far sooner, which would only begin the
/// waiting again, and a change that is cut halfway is left for the next call to finish.
const ONE_SLOW_REQUEST: Duration = Duration::from_secs(30);

/// What a call adds to the time it counts, for the hops that only forward, which take
/// a moment each, and for the timers that run a little long.
const SLACK_FOR_THE_TIMERS: Duration = Duration::from_secs(1);

/// When a call of two slow attempts of `attempt` each has to end, made from `sent` by
/// a client that knows `seeds` nodes, gives a connection `connect`, and pauses
/// `retry_pause` between its hops.
///
/// The exchange makes a second attempt only when it gets its whole time, which the
/// first uses up to the last of its own. The way to the leader is paid by the call:
/// before each of its two attempts every other seed may be tried first, and either
/// forward the request, which takes a pause, or not answer, which takes the time of a
/// connection and a pause; and a pause follows every hop. A leader the client
/// remembers from an earlier call is tried first, and may not be reached either:
/// that is counted once. Room is left for both attempts, for four pauses, for every
/// other seed not to answer before each attempt and for that leader once, and for a
/// second for the hops that only forward and for the timers. A leader that stays
/// unreachable takes the time of a connection and a pause as often as it is named,
/// which the call does not count: that leaves it one attempt or none.
pub(crate) fn slow_call_ends(
    sent: Instant,
    attempt: Duration,
    connect: Duration,
    retry_pause: Duration,
    seeds: usize,
) -> Instant {
    let others = u32::try_from(seeds.saturating_sub(1)).unwrap_or(u32::MAX);
    let not_answering = connect
        .saturating_add(retry_pause)
        .saturating_mul(others * 2 + 1);
    sent + attempt.saturating_mul(2)
        + retry_pause.saturating_mul(4)
        + not_answering
        + SLACK_FOR_THE_TIMERS
}

/// Sends management requests to the cluster of one
/// [`DirectoryClient`](crate::client::DirectoryClient).
#[derive(Clone, Debug)]
pub struct AdminClient {
    transport: SharedTransport,
}

impl AdminClient {
    pub(crate) fn new(transport: SharedTransport) -> Self {
        Self { transport }
    }

    /// Hand the identity, the lease policy and the initial voters to an empty node.
    ///
    /// The call returns once a leader that a quorum follows has the cluster configured
    /// and readable, and names the voters the cluster has. A cluster that exists already
    /// is formed again only as it is: repeating the same values is accepted, another
    /// lease policy and other voters are each refused and told apart.
    pub async fn bootstrap(
        &self,
        lease: LeasePolicy,
        voters: impl IntoIterator<Item = VoterEndpoint>,
    ) -> Result<Vec<NodeId>, AdminError> {
        let request = BootstrapRequest {
            cluster: self.cluster(),
            lease,
            voters: voters.into_iter().collect(),
        };
        match self.send(PATH_BOOTSTRAP, &request).await? {
            AdminReply::Bootstrapped { voters } => Ok(voters),
            refused => Err(AdminError::Refused(refused)),
        }
    }

    /// Add a voter as a learner. The call returns once the voter caught up with the
    /// leader, which is when it can be made a voter.
    ///
    /// A learner that did not catch up within the time the node gives it is refused as
    /// [`AdminReply::LearnerBehind`]. It stays a learner: asking again says whether it
    /// caught up since. Should the cluster not have committed the learner when that
    /// time is over, as without a quorum, the call ends [`AdminError::Unavailable`]
    /// with [`crate::protocol::UnavailableReason::Timeout`] instead.
    pub async fn add_learner(&self, voter: VoterEndpoint) -> Result<NodeId, AdminError> {
        let request = AddLearnerRequest {
            cluster: self.cluster(),
            voter,
        };
        // A node answers once the learner caught up, or once it gave up waiting for
        // it. Two attempts: a node that is not the leader sends the request on.
        let sent = Instant::now();
        let outcome = exchange_attempts(
            &self.transport,
            PATH_LEARNERS,
            &request,
            self.two_slow_attempts_end(sent),
            self.slow_attempt(),
        )
        .await;
        match self.heard(outcome)? {
            AdminReply::LearnerAdded { voter } => Ok(voter),
            refused => Err(AdminError::Refused(refused)),
        }
    }

    /// Replace the set of voters. A voter that is not a member yet has to be a learner.
    ///
    /// A voter that was taken out has to be added as a learner again first: it left the
    /// cluster altogether.
    ///
    /// The change is made one voter at a time, each as one entry of the log, and the
    /// call returns once the cluster committed the last of them. It can be refused,
    /// with nothing of the change made or with part of it made and kept:
    ///
    /// - [`AdminReply::NotALearner`]: a voter that should come is no member, or is a
    ///   learner that did not replicate what the cluster committed within the time the
    ///   node gives it ([`AdminReply::LearnerBehind`]). A learner that stopped is said
    ///   to be behind after that time, 10 seconds.
    /// - [`AdminReply::MembershipRefused`]: no voter was given, the cluster took no
    ///   change in the time the node gives it, or Raft refused it for another reason.
    ///
    /// The call gives two attempts of 30 seconds each, or of the time the client gives
    /// an attempt where that is longer. Both are the leader's when the way to it is
    /// what the call counts: before each attempt every other seed the client knows
    /// may be tried once, and either forward the request or not be reached. A seed
    /// that is reached but says nothing takes one of the two attempts itself, as it
    /// may have taken the request. A hop where a node answers without naming a
    /// leader costs a pause more: the call has room for one, and for more only
    /// within a second in all. Should every seed in a row not be reached, the call
    /// ends at once with [`crate::protocol::UnavailableReason::Unreachable`] or with
    /// the reason a node of the cluster gave before, after one attempt or none. A
    /// seed that is reached while the leader it names is not reached keeps being
    /// asked until the time is up, and the call ends the same way. A leader
    /// remembered from an earlier call and not reached is counted once; one that
    /// stays unreachable takes that time as often as it is named, which leaves it one
    /// attempt or none.
    ///
    /// An entry that the cluster cannot commit is waited for by the node without end:
    /// the call ends [`AdminError::Unavailable`] after that, with the reason a node
    /// last gave, or [`crate::protocol::UnavailableReason::Timeout`], or
    /// [`crate::protocol::UnavailableReason::Unreachable`] where the last node that
    /// did not answer was not reached. Whatever the call committed by then stands,
    /// which is nothing when the entry that cannot commit is the first.
    /// The change is idempotent: asking again goes on from where the cluster is.
    pub async fn change_voters(
        &self,
        voters: impl IntoIterator<Item = NodeId>,
    ) -> Result<Vec<NodeId>, AdminError> {
        let request = ChangeVotersRequest {
            cluster: self.cluster(),
            voters: voters.into_iter().collect(),
        };
        // As for adding a learner: a node may work on this for long, and cutting an
        // attempt short would leave a change halfway.
        let sent = Instant::now();
        let outcome = exchange_attempts(
            &self.transport,
            PATH_VOTERS,
            &request,
            self.two_slow_attempts_end(sent),
            self.slow_attempt(),
        )
        .await;
        match self.heard(outcome)? {
            AdminReply::VotersChanged { voters } => Ok(voters),
            refused => Err(AdminError::Refused(refused)),
        }
    }

    /// The exact names `principal` may claim, as the cluster keeps them.
    ///
    /// `grants` is `None` when the permissions do not name the principal: it is then
    /// held to its capabilities alone, and claims what they allow. The `revision` is
    /// what a change of the grants names as the position it read.
    pub async fn claim_permissions(
        &self,
        principal: &Principal,
    ) -> Result<PrincipalPermissions, AdminError> {
        let request = ClaimPermissionsRequest::Read {
            cluster: self.cluster(),
            principal: principal.clone(),
        };
        match self.send(PATH_PERMISSIONS, &request).await? {
            AdminReply::Permissions { revision, grants } => {
                Ok(PrincipalPermissions { revision, grants })
            }
            refused => Err(AdminError::Refused(refused)),
        }
    }

    /// Make `grants` the exact names `principal` may claim, and nothing else.
    ///
    /// A principal the permissions name may claim exactly what they grant it: a batch
    /// with any other name, or with a granted name in another mode, is refused whole
    /// and takes no name. An empty `grants` makes the principal claim nothing. The
    /// permissions say nothing of names already held.
    ///
    /// The change is made only while the permissions are at `expected_revision`, the
    /// position a read or an earlier change answered, or `None` before any change. One
    /// that arrives late is refused with [`AdminReply::StalePermissions`] and changes
    /// nothing: read again and send it with that position. A request sent again after
    /// its reply was lost is answered with the permissions as they are.
    pub async fn set_claim_permissions(
        &self,
        principal: &Principal,
        expected_revision: Option<Revision>,
        grants: impl IntoIterator<Item = Claim>,
    ) -> Result<PrincipalPermissions, AdminError> {
        let request = ClaimPermissionsRequest::Replace {
            cluster: self.cluster(),
            principal: principal.clone(),
            expected_revision,
            grants: grants.into_iter().collect(),
        };
        match self.send(PATH_PERMISSIONS, &request).await? {
            AdminReply::Permissions { revision, grants } => {
                Ok(PrincipalPermissions { revision, grants })
            }
            refused => Err(AdminError::Refused(refused)),
        }
    }

    fn cluster(&self) -> ClusterId {
        self.transport.cluster
    }

    /// How long one attempt of a request a node works on for long waits: the time
    /// such a request needs, or the time the client gives an attempt, whichever is
    /// longer. A connection is given a little less than the time the client gives an
    /// attempt, and an attempt has to outlast it to tell a node that cannot be reached
    /// from one that may have taken the request.
    fn slow_attempt(&self) -> Duration {
        ONE_SLOW_REQUEST.max(self.transport.timings.attempt_timeout)
    }

    /// When a call of two slow attempts made from `sent` has to end: see
    /// [`slow_call_ends`].
    fn two_slow_attempts_end(&self, sent: Instant) -> Instant {
        let timings = &self.transport.timings;
        slow_call_ends(
            sent,
            self.slow_attempt(),
            timings.connect_timeout(),
            timings.retry_pause,
            self.transport.router.seed_count(),
        )
    }

    /// Send one management request and return the reply of the cluster.
    ///
    /// Every management request is idempotent, so an attempt whose outcome is unknown is
    /// resent as a matter of course.
    async fn send<B: Serialize>(&self, path: &str, request: &B) -> Result<AdminReply, AdminError> {
        self.heard(exchange(&self.transport, path, request).await)
    }

    /// The reply of the cluster in `outcome`, or why none came.
    fn heard(&self, outcome: ExchangeOutcome<AdminReply>) -> Result<AdminReply, AdminError> {
        match outcome {
            ExchangeOutcome::Answered { value, .. } => Ok(value),
            ExchangeOutcome::Refused { reason } => Err(AdminError::NotAllowed(reason)),
            ExchangeOutcome::Unresolved { reason, .. } => Err(AdminError::Unavailable(reason)),
            ExchangeOutcome::ClusterMismatch { served } => Err(AdminError::ClusterMismatch {
                expected: self.cluster(),
                served,
            }),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use tokio::time::Instant;

    use super::AdminClient;
    use super::SLACK_FOR_THE_TIMERS;
    use crate::client::ClientTimings;
    use crate::client::transport::Transport;
    use crate::id::ClusterId;

    fn admin_with(timings: ClientTimings) -> AdminClient {
        AdminClient {
            transport: std::sync::Arc::new(Transport::new(
                reqwest::Client::new(),
                ClusterId::mint(),
                vec!["127.0.0.1:9".to_owned(), "127.0.0.1:10".to_owned()],
                timings,
            )),
        }
    }

    #[test]
    fn two_whole_slow_attempts_fit_in_the_time_a_call_has_however_the_client_is_timed() {
        for attempt_timeout in [
            Duration::from_millis(100),
            Duration::from_secs(2),
            Duration::from_secs(40),
        ] {
            for retry_pause in [Duration::from_millis(50), Duration::from_secs(2)] {
                let admin = admin_with(ClientTimings {
                    attempt_timeout,
                    retry_pause,
                    ..ClientTimings::default()
                });
                let sent = Instant::now();
                let attempt = admin.slow_attempt();
                let ends = admin.two_slow_attempts_end(sent) - sent;
                let connect = admin.transport.timings.connect_timeout();

                // Both attempts use all of their time, four pauses go with the hops
                // around them, the one other seed the client knows may not answer
                // before each attempt, and a leader remembered from an earlier call may
                // not be reached first: that costs a connection and a pause each time.
                // Room is left for all of it.
                let not_answering = (connect + retry_pause) * 3;
                let counted = attempt * 2 + retry_pause * 4 + not_answering;
                assert!(ends >= counted + SLACK_FOR_THE_TIMERS);
                assert!(ends > counted);

                // And an attempt outlasts the time a connection is given, which comes
                // of the client's own attempt, however long that is.
                assert!(
                    attempt > connect,
                    "an attempt of {attempt:?} against a connection given {connect:?}"
                );
            }
        }
    }
}
