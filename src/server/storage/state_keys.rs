//! The keys of the `sm_meta` column family of a generation.

/// The last log id the generation applied.
pub(crate) const LAST_APPLIED: &str = "last_applied_log";

/// The membership as the generation last kept it.
pub(crate) const LAST_MEMBERSHIP: &str = "last_membership";

/// The identity of the cluster, written by `ConfigureCluster`.
pub(crate) const CLUSTER: &str = "cluster";

/// The lease policy of the cluster, written by `ConfigureCluster`.
pub(crate) const LEASE: &str = "lease_policy";

/// Which names each principal may claim, written by `SetClaimPermissions`.
pub(crate) const CLAIM_PERMISSIONS: &str = "claim_permissions";
