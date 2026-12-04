//! The `ConfigureCluster` transition.

use crate::id::ClusterId;

use crate::server::state_machine::CommandReply;
use crate::server::state_machine::Effect;
use crate::server::state_machine::LeasePolicy;
use crate::server::state_machine::Rejection;
use crate::server::state_machine::transition::Transition;

/// Fix the identity and the lease policy of the cluster, once.
///
/// Repeating the same configuration is accepted, so a bootstrap whose reply was lost
/// can be retried. The identity and the policy never change afterwards under the same
/// history.
pub(super) fn configure(
    cluster: &mut Option<ClusterId>,
    lease: &mut Option<LeasePolicy>,
    id: ClusterId,
    policy: LeasePolicy,
) -> Transition {
    match (*cluster, *lease) {
        (Some(existing), Some(existing_policy)) => {
            if existing == id && existing_policy == policy {
                Transition::unchanged(CommandReply::ClusterConfigured)
            } else {
                Transition::refused(Rejection::ClusterAlreadyConfigured { cluster: existing })
            }
        }
        _ => {
            *cluster = Some(id);
            *lease = Some(policy);
            Transition::changed(
                CommandReply::ClusterConfigured,
                vec![Effect::ClusterConfigured { cluster: id }],
            )
        }
    }
}
