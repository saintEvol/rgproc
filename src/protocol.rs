//! The wire protocol between a client and a directory node: what travels on the
//! authenticated HTTPS connection. Node replies always name the cluster they are for,
//! so a caller that was redirected recognizes a node of another cluster.

mod add_learner_request;
mod admin_reply;
mod authority;
mod bootstrap_request;
mod capability;
mod change_voters_request;
mod claim_permissions_request;
mod group_reply;
mod inspect_reply;
mod inspect_request;
mod interrupt;
mod leader_hint;
mod lookup_request;
mod node_reply;
mod node_status;
mod open_request;
mod refusal;
mod session_request;
mod unavailable_reason;
mod voter_endpoint;
mod watch_frame;
mod watch_request;

pub use add_learner_request::AddLearnerRequest;
pub use admin_reply::AdminReply;
pub use authority::Authority;
pub use bootstrap_request::BootstrapRequest;
pub use capability::Capability;
pub use change_voters_request::ChangeVotersRequest;
pub use claim_permissions_request::ClaimPermissionsRequest;
pub use group_reply::GroupReply;
pub use inspect_reply::InspectReply;
pub use inspect_request::InspectRequest;
pub use interrupt::Interrupt;
pub use leader_hint::LeaderHint;
pub use lookup_request::LookupRequest;
pub use node_reply::NodeReply;
pub use node_status::NodeStatus;
pub use open_request::OpenRequest;
pub use refusal::Refusal;
pub use session_request::SessionRequest;
pub use unavailable_reason::UnavailableReason;
pub use voter_endpoint::VoterEndpoint;
pub use watch_frame::WATCH_HEARTBEAT;
pub use watch_frame::WatchFrame;
pub use watch_request::WatchRequest;

/// Open a session.
pub(crate) const PATH_SESSIONS: &str = "/v1/sessions";
/// Send one command or renew of a session.
pub(crate) const PATH_COMMANDS: &str = "/v1/session-commands";
/// Look up the ready holder of an exclusive name.
pub(crate) const PATH_WHEREIS: &str = "/v1/whereis";
/// List the ready members of a group.
pub(crate) const PATH_MEMBERS: &str = "/v1/members";
/// Inspect names with every holder and phase.
pub(crate) const PATH_INSPECT: &str = "/v1/inspect";
/// Watch one name.
pub(crate) const PATH_WATCH: &str = "/v1/watch";
/// What one node reports about itself.
pub(crate) const PATH_STATUS: &str = "/v1/status";
/// Hand the initial voter configuration to an empty node.
pub(crate) const PATH_BOOTSTRAP: &str = "/v1/admin/bootstrap";
/// Add a voter as a learner and wait for it to catch up.
pub(crate) const PATH_LEARNERS: &str = "/v1/admin/learners";
/// Replace the set of voters.
pub(crate) const PATH_VOTERS: &str = "/v1/admin/voters";
/// Read the exact names a principal may claim, or replace them.
pub(crate) const PATH_PERMISSIONS: &str = "/v1/admin/claim-permissions";
