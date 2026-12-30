//! The client listener: registration, lookups, watches and management over the
//! authenticated HTTPS connection for clients and tools.
//!
//! Every request names the cluster the caller fixed; a node of another cluster refuses
//! it before doing anything. Every reply names the cluster the node serves.

mod admin_api;
mod admin_reply;
mod api_context;
mod bootstrap_api;
mod caught_up;
// The file of `ClientApi` is named after its type, as this crate's layout rules say. That the type is also named after its module is what the lint objects to.
#[expect(clippy::module_inception)]
mod client_api;
mod command_api;
// What a node does when Raft stops is of interest to whoever works with Raft, the
// watcher of the leases included.
pub(super) mod forwarding;
mod lookup_api;
mod lookup_barrier;
mod members;
mod permissions_api;
mod reply;
mod status_api;
mod step_refused;
mod voter_step;
mod voters_report;
mod watch_api;

pub(crate) use api_context::ApiContext;
pub(crate) use client_api::ClientApi;
